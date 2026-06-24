#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <cassert>
#include <poll.h>
#include <sys/timerfd.h>
#include <cstring>
#include <unistd.h>

using namespace std;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
/* Used for timers per connection */
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

static int max_window_seq = 10;
static int send_delay;

int send_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);

    /* We will write code here as to not have sync problems with sender_handler */

    struct connection *con = cons[conn_id];

    /*
        # Divide the data received from the application into optimal-sized 
        # fragments and place them sequentially into our ring buffer
    */
    while (size < len) {

        /*
            ! Internal flow control: if the number of queued packets exceeds 
            ! the physical capacity of the buffer (WINDOW_SIZE), we forcefully stop
        */
        uint16_t in_flight = (uint16_t)(con->next_seq_num - con->send_base);
        if (in_flight >= WINDOW_SIZE)
            break;

        int chunk = len - size;
        if (chunk > MAX_DATA_SIZE)
            chunk = MAX_DATA_SIZE;

        /* Calculate the wrapping position for the next packet */
        int index = con->next_seq_num % WINDOW_SIZE;
        memcpy(con->window_sender[index].data, buffer + size, chunk);

        con->window_sender[index].len = chunk;
        con->window_sender[index].seq_num = con->next_seq_num;
        con->window_sender[index].is_valid = true;

        con->next_seq_num++;
        size += chunk;

    }

    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    /*
        ? If there wasn't enough room to push even a single byte, we 
        ? tell the application to wait (non-blocking behavior)
    */
    if (size <= 0)
        return -1;

    return size;
}

void *sender_handler(void *arg)
{
    int res = 0;
    char buf[MAX_SEGMENT_SIZE];

    while (1) {

        if (cons.size() == 0) {
            continue;
        }
        int conn_id = -1;
        do {
            res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        /* Handle segment received from the receiver. We use this between locks
        as to not have synchronization issues with the send_data calls which are
        on the main thread */

        struct connection *con = cons[conn_id];

        /* This means the packet at the base of the window was dropped by the network (timeout)*/
        if (res == -1) {
            /* Taking the index of the window*/
            int index = con->send_base % WINDOW_SIZE;
            struct window_slot *slot = &con->window_sender[index];
            if (slot->is_valid) {
                /* If the slot is valid, we sent the packet with exactly details (TYPE_DATA)*/
                struct poli_tcp_data_hdr *hdr = (struct poli_tcp_data_hdr *)buf;
                hdr->protocol_id = POLI_PROTOCOL_ID;
                hdr->conn_id = (uint8_t)con->conn_id;
                hdr->type = TYPE_DATA;
                hdr->seq_num = slot->seq_num;
                hdr->len = (uint16_t)slot->len;

                memcpy(buf + sizeof(*hdr), slot->data, slot->len);
                sendto(con->sockfd, buf, sizeof(*hdr) + slot->len, 0, (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
            }

        } else if (res > 0) {
            /* We successfully received an ACK from the receiver */
            struct poli_tcp_ctrl_hdr *ack = (struct poli_tcp_ctrl_hdr *)buf;

            if (ack->protocol_id == POLI_PROTOCOL_ID && ack->type == TYPE_ACK) {
                uint16_t ack_num = ack->ack_num;
                uint16_t diff = (uint16_t) (ack_num - con->send_base);

                /*
                    If the ACK is not outdated/expired (diff is small), we invalidate 
                    the slots already received by the client and slide send_base forward
                */
                while (con->send_base != ack_num && diff <= WINDOW_SIZE) {
                    int index = con->send_base % WINDOW_SIZE;
                    con->window_sender[index].is_valid = false;
                    con->send_base++;
                    diff = (uint16_t)(ack_num - con->send_base);
                }

                /* Prevent synchronization indices overflow */
                if ((uint16_t)(con->last_seq_num - con->send_base) > WINDOW_SIZE)
                    con->last_seq_num = con->send_base;

                /* Update the remaining space reported by the client */
                con->remote_window = ack->recv_window;
            }
        }

        /* # Send pending section */

        /*
            ! Calculate the effective window: the minimum between the congestion
            ! limit (BDP) and the receiver's physical limitation
        */
        int eff_window = con->max_window_seq;
        if (con->remote_window < (uint16_t)eff_window)
            eff_window = con->remote_window;

        /*
            Iterate between what we have already physically sent (last_seq_num) and 
            what was freshly queued by the application (next_seq_num)
        */
        while (con->last_seq_num != con->next_seq_num) {

            uint16_t in_flight = (uint16_t) (con->last_seq_num - con->send_base);

            if (in_flight >= (uint16_t)eff_window) {
                break;
            }

            /* Sending the new packet if it is valid */
            int index = con->last_seq_num % WINDOW_SIZE;
            struct window_slot *slot = &con->window_sender[index];

            if (slot->is_valid) {
                struct poli_tcp_data_hdr *hdr = (struct poli_tcp_data_hdr *)buf;

                hdr->protocol_id = POLI_PROTOCOL_ID;
                hdr->conn_id = (uint8_t)con->conn_id;
                hdr->type = TYPE_DATA;
                hdr->seq_num = slot->seq_num;
                hdr->len = (uint16_t)slot->len;

                memcpy(buf + sizeof(*hdr), slot->data, slot->len);

                sendto(con->sockfd, buf, sizeof(*hdr) + slot->len, 0, (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
            }

            con->last_seq_num++;

        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }
}

int setup_connection(uint32_t ip, uint16_t port)
{
    /* Implement the sender part of the Three Way Handshake. Blocks
    until the connection is established */

    struct connection *con = (struct connection *)malloc(sizeof(struct connection));
    int conn_id = 0;
    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);

    /* This can be used to set a timer on a socket */
    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 100000;
    if (setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO,&tv,sizeof(tv)) < 0) {
        perror("Error");
    }

    /* We will send the SYN on 8031. Then we will receive a SYN-ACK with the connection
     * port. We can use con->sockfd for both cases, but we will need to update server_addr
     * with the port received via SYN-ACK */

    struct sockaddr_in server;
    memset(&server, 0, sizeof(server));
    server.sin_family = AF_INET;
    server.sin_addr.s_addr = ip;
    server.sin_port = port;

    /* Building the SYN type control header */
    struct poli_tcp_ctrl_hdr syn;
    memset(&syn, 0, sizeof(syn));
    syn.protocol_id = POLI_PROTOCOL_ID;
    syn.conn_id = (uint8_t)conn_id;
    syn.type = TYPE_SYN;

    char reply[MAX_SEGMENT_SIZE];
    struct sockaddr_in from;
    socklen_t fromlen = sizeof(from);
    int n;

    /*
        Send SYN on port 8032 and wait for the response,
        it resides in a while loop to handle retransmissions upon timeout
    */
    while(1) {
        sendto(con->sockfd, &syn, sizeof(syn), 0, (struct sockaddr *)&server, sizeof(server));
        n = recvfrom(con->sockfd, reply, sizeof(reply), 0, (struct sockaddr *)&from, &fromlen);
        if (n > 0)
            break;
    }

    /* We received the SYN-ACK from the server */
    struct poli_tcp_ctrl_hdr *syn_ack = (struct poli_tcp_ctrl_hdr *)reply;
    if (syn_ack->protocol_id == POLI_PROTOCOL_ID && syn_ack->type == TYPE_SYN_ACK) {

        uint16_t data_port;
        memcpy(&data_port, reply + sizeof(struct poli_tcp_ctrl_hdr), sizeof(uint16_t));

        con->conn_id = syn_ack->conn_id;
        conn_id = con->conn_id;

        server.sin_port = data_port;
        con->servaddr = server;

        con->remote_window = syn_ack->recv_window;
    }

    /* Sending the final ACK type packet towards */
    struct poli_tcp_ctrl_hdr ack;
    memset(&ack, 0, sizeof(ack));
    ack.protocol_id = POLI_PROTOCOL_ID;
    ack.conn_id = con->conn_id;
    ack.type = TYPE_ACK;

    sendto(con->sockfd, &ack, sizeof(ack), 0, (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    /* Reseting the structure for new packet transfer */
    con->send_base = 0;
    con->next_seq_num = 0;
    con->last_seq_num = 0;
    con->max_window_seq = max_window_seq;
    memset(con->window_sender, 0, sizeof(con->window_sender));

    /* Since we can have multiple connection, we want to know if data is available
       on the socket used by a given connection. We use POLL for this */
    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    /* This creates a timer and sets it to trigger every 1 sec. We use this
       to know if a timeout has happend on our connection */
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;
    int timeout = TIMEOUT_SEND(send_delay);     
    spec.it_value.tv_sec = timeout / 1000;    
    spec.it_value.tv_nsec = (timeout % 1000) * 1000000L;    
    spec.it_interval.tv_sec = timeout / 1000;    
    spec.it_interval.tv_nsec = (timeout % 1000) * 1000000L;    
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);    
    fdmax++;


    pthread_mutex_init(&con->con_lock, NULL);
    cons.insert({conn_id, con});

    DEBUG_PRINT("Connection established!");

    return conn_id;
}

void init_sender(int speed, int delay)
{
    pthread_t thread1;
    int ret;

    /* Create a thread that will*/

    /* Calculate the optimal window size using the Bandwidth-Delay Product model */
    send_delay = delay;
    long bdp_bits = (long)speed * 1000000L * (long)delay / 1000L;
    long bdp_bytes = bdp_bits / 8;
    max_window_seq = (int)(bdp_bytes * 2 / MAX_DATA_SIZE);
    if (max_window_seq < 4)
        max_window_seq = 4;
    if (max_window_seq > WINDOW_SIZE)
        max_window_seq = WINDOW_SIZE;

    ret = pthread_create( &thread1, NULL, sender_handler, NULL);
    assert(ret == 0);
}
