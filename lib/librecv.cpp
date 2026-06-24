#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <poll.h>
#include <cassert>
#include <sys/timerfd.h>
#include <cstring>
#include <unistd.h>

using namespace std;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

/* Socket bound to port 8032 */
static int listen_sock = -1;
static int max_recv_slots = 18;

int recv_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    /* We will write code here as to not have sync problems with recv_handler */
    
    /*
        * The outer loop ensures the function acts in a blocking manner.
        * If there is no contiguous data available yet (size == 0), the function 
        * will yield the CPU via usleep and try again, waiting for packets
    */
    while (size == 0) {
        pthread_mutex_lock(&cons[conn_id]->con_lock);

        struct connection *con = cons[conn_id];

        /*
            # Extract data from the ring buffer as long as we have valid 
            # packets placed in order (no gaps between them).
        */
        while (size < len) {

            int index = con->read_base % WINDOW_SIZE;

            if (!con->window_client[index].is_valid || con->window_client[index].seq_num != con->read_base)
                break;

            int avail = con->window_client[index].len;
            /* We put how much we copy the data by minimum between the diff and length of the window */
            int to_copy = (len - size < avail) ? (len - size) : avail;

            memcpy(buffer + size, con->window_client[index].data, to_copy);
            size += to_copy;

            /*
                If we consumed the entire payload of this slot, we invalidate it
                so the network can reuse it, and we advance the read base
            */
            if (to_copy == avail) {
                con->window_client[index].is_valid = false;
                con->read_base++;
            } else {
                /*
                    If the application requested less data than the packet holds,
                    we shift the remaining data to the beginning of the slot.
                */
                memmove(con->window_client[index].data, con->window_client[index].data + to_copy, avail - to_copy);
                con->window_client[index].len -= to_copy;
                break;
            }

        }
        pthread_mutex_unlock(&cons[conn_id]->con_lock);

        /*
            ! Crucial: if we haven't read anything, we yield the CPU for 10ms 
            ! so the receiver_handler thread has a chance to receive new packets
        */
        if (size == 0)
            usleep(10000);
    }

    return size;
}

void *receiver_handler(void *arg)
{

    char segment[MAX_SEGMENT_SIZE];
    int res;
    DEBUG_PRINT("Starting recviver handler\n");

    while (1) {

        int conn_id = -1;
        do {
            res = recv_message_or_timeout(segment, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        /* Handle segment received from the sender. We use this between locks
        as to not have synchronization issues with the recv_data calls which are
        on the main thread */

        struct connection *con = cons[conn_id];

        /* ? If we successfully received a packet from the network */
        if (res > 0) {
            struct poli_tcp_data_hdr *hdr = (struct poli_tcp_data_hdr *)segment;

            if (hdr->protocol_id == POLI_PROTOCOL_ID && hdr->type == TYPE_DATA) {
                uint16_t seq = hdr->seq_num;
                char *payload = segment + sizeof(struct poli_tcp_data_hdr);
                int payload_len = hdr->len;

                uint16_t diff = (uint16_t)(seq - con->read_base);

                /*
                    Verify if the packet belongs to the current valid window 
                    (it's not a heavily delayed packet or too far in the future)
                */
                if (diff < (uint16_t)con->max_recv_slots) {
                    int index = seq % WINDOW_SIZE;

                    /*
                        If the slot is free, save the packet (Selective Repeat),
                        even if it arrived out-of-order, we cache it at its index.
                    */
                    if (!con->window_client[index].is_valid) {
                        memcpy(con->window_client[index].data, payload, payload_len);
                        con->window_client[index].len = payload_len;
                        con->window_client[index].seq_num = seq;
                        con->window_client[index].is_valid = true;
                    }

                        /*
                            ? If we filled a 'gap', we slide the recv_base forward as much 
                            ? as possible over all contiguous received packets (Cumulative ACK)
                        */
                    while (con->window_client[con->recv_base % WINDOW_SIZE].is_valid &&
                            con->window_client[con->recv_base % WINDOW_SIZE].seq_num == con->recv_base)
                        con->recv_base++;
                }

                /*
                    ! Calculate the remaining free space (Flow Control) to advertise 
                    ! it back to the sender within the recv_window field
                */
                int occupied = 0;
                for (uint16_t s = con->read_base; s != (uint16_t)(con->read_base + con->max_recv_slots); s++) {
                    if (con->window_client[s % WINDOW_SIZE].is_valid)
                        occupied++;
                }
                int free_slots = con->max_recv_slots - occupied;
                if (free_slots < 0)
                    free_slots = 0;

                struct poli_tcp_ctrl_hdr ack;
                memset(&ack, 0, sizeof(ack));
                ack.protocol_id = POLI_PROTOCOL_ID;
                ack.conn_id = (uint8_t)con->conn_id;
                ack.type = TYPE_ACK;
                ack.ack_num = con->recv_base;
                ack.recv_window = (uint16_t)free_slots;

                sendto(con->sockfd, &ack, sizeof(ack), 0, (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
            }
        } else if (res == -1) {
            /*
                ? Else, timeout, we haven't received anything new, which most likely 
                ? means the last ACK we sent was dropped by the network
            */
            int occupied = 0;
            for (uint16_t s = con->read_base; s != (uint16_t)(con->read_base + con->max_recv_slots); s++) {
                if (con->window_client[s % WINDOW_SIZE].is_valid)
                    occupied++;
            }
            int free_slots = con->max_recv_slots - occupied;
            if (free_slots < 0)
                free_slots = 0;

            struct poli_tcp_ctrl_hdr ack;
            memset(&ack, 0, sizeof(ack));
            ack.protocol_id = POLI_PROTOCOL_ID;
            ack.conn_id = (uint8_t)con->conn_id;
            ack.type = TYPE_ACK;
            ack.ack_num = con->recv_base;
            ack.recv_window = (uint16_t)free_slots;

            sendto(con->sockfd, &ack, sizeof(ack), 0, (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }

    
}

int wait4connect(uint32_t ip, uint16_t port)
{
    /* TODO: Implement the Three Way Handshake on the receiver part. This blocks
     * until a connection is established. */

    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    int conn_id = cons.size() + 1;

    char buf[MAX_SEGMENT_SIZE];
    struct sockaddr_in client_addr;
    socklen_t len_client = sizeof(client_addr);

    /*
        # Listen on the main socket (8032) only for SYN packets and
        # ignore packets smaller than the header or having a different type
    */
    while(1) {
        int n = recvfrom(listen_sock, buf, sizeof(buf), 0, (struct sockaddr *)&client_addr, &len_client);

        if (n < (int) sizeof(struct poli_tcp_ctrl_hdr))
            continue;

        struct poli_tcp_ctrl_hdr *syn = (struct poli_tcp_ctrl_hdr *)buf;
        if (syn->protocol_id == POLI_PROTOCOL_ID && syn->type == TYPE_SYN)
            break;
    }

    /* Receive SYN on the connection socket. Create a new socket and bind it to
     * the chosen port. Send the data port number via SYN-ACK to the client */
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (con->sockfd < 0) {
        free(con);
        return -1;
    }

    struct sockaddr_in bind_addr;
    memset(&bind_addr, 0, sizeof(bind_addr));
    bind_addr.sin_family = AF_INET;
    bind_addr.sin_addr.s_addr = INADDR_ANY;
    bind_addr.sin_port = 0;

    int ret = bind(con->sockfd, (struct sockaddr *)&bind_addr, sizeof(bind_addr));
    assert(ret == 0);

    socklen_t bind_len = sizeof(bind_addr);
    getsockname(con->sockfd, (struct sockaddr *)&bind_addr, &bind_len);

    uint16_t data_port = bind_addr.sin_port;

    con->servaddr = client_addr;
    con->conn_id = conn_id;

    /*
        * Build the SYN-ACK packet and embed the newly chosen port 
        * (data_port) inside its payload.
    */
    char syn_ack_buf[sizeof(struct poli_tcp_ctrl_hdr) + sizeof(uint16_t)];
    struct poli_tcp_ctrl_hdr *syn_ack = (struct poli_tcp_ctrl_hdr *)syn_ack_buf;

    memset(syn_ack, 0, sizeof(*syn_ack));
    syn_ack->protocol_id = POLI_PROTOCOL_ID;
    syn_ack->conn_id = (uint8_t)conn_id;
    syn_ack->type = TYPE_SYN_ACK;
    syn_ack->recv_window = (uint16_t)max_recv_slots;

    memcpy(syn_ack_buf + sizeof(struct poli_tcp_ctrl_hdr), &data_port, sizeof(uint16_t));

    sendto(listen_sock, syn_ack_buf, sizeof(syn_ack_buf), 0, (struct sockaddr *)&client_addr, sizeof(client_addr));

    /* This can be used to set a timer on a socket, useful once we received a
     * SYN. You may want to disable by setting the time to 0 (tv_sec = 0,
     * tv_usec = 0)
     */
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }

    bool got_early_data = false;
    int early_data_len = 0;
    char early_data_buf[MAX_SEGMENT_SIZE];

    while (1) {
        struct sockaddr_in from;
        socklen_t fromlen = sizeof(from);
        int n = recvfrom(con->sockfd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &fromlen);

        if (n >= (int)sizeof(struct poli_tcp_ctrl_hdr)) {

            struct poli_tcp_ctrl_hdr *ack_hdr = (struct poli_tcp_ctrl_hdr *)buf;

            if (ack_hdr->protocol_id == POLI_PROTOCOL_ID && ack_hdr->type == TYPE_ACK)
                break;

            /*
                ! If the client's ACK was dropped by the network, the client 
                ! will still start sending DATA and if we receive DATA, we save the packet 
                ! and declare the handshake complete to avoid getting stuck
            */
            if (ack_hdr->protocol_id == POLI_PROTOCOL_ID && ack_hdr->type == TYPE_DATA) {
                got_early_data = true;
                early_data_len = n;
                memcpy(early_data_buf, buf, early_data_len);
                break;
            }
        }

        sendto(listen_sock, syn_ack_buf, sizeof(syn_ack_buf), 0, (struct sockaddr *)&client_addr, sizeof(client_addr));
    }

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    /* # Reseting the sequences indices for the new transfers */
    con->recv_base = 0;
    con->read_base = 0;
    con->max_recv_slots = max_recv_slots;
    memset(con->window_client, 0, sizeof(con->window_client));

    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on a connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 1;    
    spec.it_value.tv_nsec = 0;    
    spec.it_interval.tv_sec = 1;    
    spec.it_interval.tv_nsec = 0;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;    

    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});

    /* ! Process the early DATA segment that arrived before ACK completed handshake */
    if (got_early_data) {
        struct poli_tcp_data_hdr *hdr = (struct poli_tcp_data_hdr *)early_data_buf;
        if (hdr->protocol_id == POLI_PROTOCOL_ID && hdr->type == TYPE_DATA) {
            uint16_t seq = hdr->seq_num;
            char *payload = early_data_buf + sizeof(struct poli_tcp_data_hdr);
            int payload_len = hdr->len;

            uint16_t diff = (uint16_t)(seq - con->read_base);
            if (diff < (uint16_t)con->max_recv_slots) {
                int idx = seq % WINDOW_SIZE;
                if (!con->window_client[idx].is_valid) {
                    memcpy(con->window_client[idx].data, payload, payload_len);
                    con->window_client[idx].len = payload_len;
                    con->window_client[idx].seq_num = seq;
                    con->window_client[idx].is_valid = true;
                }
                while (con->window_client[con->recv_base % WINDOW_SIZE].is_valid &&
                        con->window_client[con->recv_base % WINDOW_SIZE].seq_num == con->recv_base)
                    con->recv_base++;
            }

            /* Send ACK for the early segment */
            int occupied = 0;
            for (uint16_t s = con->read_base; s != (uint16_t)(con->read_base + con->max_recv_slots); s++) {
                if (con->window_client[s % WINDOW_SIZE].is_valid)
                    occupied++;
            }
            int free_slots = con->max_recv_slots - occupied;
            if (free_slots < 0) free_slots = 0;

            struct poli_tcp_ctrl_hdr ack;
            memset(&ack, 0, sizeof(ack));
            ack.protocol_id = POLI_PROTOCOL_ID;
            ack.conn_id     = (uint8_t)con->conn_id;
            ack.type        = TYPE_ACK;
            ack.ack_num     = con->recv_base;
            ack.recv_window = (uint16_t)free_slots;
            sendto(con->sockfd, &ack, sizeof(ack), 0,
                   (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
        }
    }

    DEBUG_PRINT("Connection established!");

    return conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    pthread_t thread1;
    int ret;

    /* TODO: Create the connection socket and bind it to 8031 */

    /*
        Calculate the maximum window capacity by dividing the user-provided 
        memory space by the maximum payload size
    */
    max_recv_slots = recv_buffer_bytes / MAX_DATA_SIZE;
    if (max_recv_slots < 1)
        max_recv_slots = 1;
    if (max_recv_slots > WINDOW_SIZE)
        max_recv_slots = WINDOW_SIZE;

    /* Here we create and bind the parent listening socket */
    listen_sock = socket(AF_INET, SOCK_DGRAM, 0);
    assert(listen_sock >= 0);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(PORT_CLIENT);

    ret = bind(listen_sock, (struct sockaddr *)&addr, sizeof(addr));
    assert(ret == 0);

    ret = pthread_create( &thread1, NULL, receiver_handler, NULL);
    assert(ret == 0);
}
