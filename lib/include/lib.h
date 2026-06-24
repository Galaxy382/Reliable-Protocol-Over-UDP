
#pragma once

#include <cstdint>
#include "utils.h"
#include <arpa/inet.h>

/* Maximum segment size, change as you see fit */
#define MAX_DATA_SIZE 512
#define MAX_SEGMENT_SIZE (MAX_DATA_SIZE + sizeof(poli_tcp_data_hdr))

#define MAX_CONNECTIONS 32

/* The all types for connection useful*/
#define TYPE_SYN 1
#define TYPE_SYN_ACK 2
#define TYPE_ACK 3
#define TYPE_DATA 4

/* Declaring the window size for sliding window and the port for connection */
#define WINDOW_SIZE 500
#define PORT_CLIENT 8032

/* We initialize a structure window slot for sliding window control */
struct window_slot {

    char data[MAX_DATA_SIZE];
    int len;
    uint16_t seq_num;
    bool is_valid;

};

/* Protocol control block. Used track different parameters about a connection. 
 * Will need to be extenden to solve the homework with other parameters such as
 * last_ack or status depending on how you implement your protocol. */

struct connection {
    /* common window for both the sender and receiver. */
    /* list window: A window representation */
    int sockfd; /* socket used for this connection */
    int conn_id; /* connection identifier */
    struct sockaddr_in servaddr; /* used to identify the destination */
    pthread_mutex_t con_lock; /* Used for syncronization with the handler thread and read/send calls.*/

    /* TODO. Parameters used only by the sender */
    struct window_slot window_sender[WINDOW_SIZE];
    /* Transmission base window: seq_num of the oldest packet send that has not ACK comfirmed */
    uint16_t send_base;
    /* Seq_num that is attributed to the next packet generated in send_data function */
    uint16_t next_seq_num;
    /* Seq_num that is attributed to the next packet that must be in network by sender_handler function */
    uint16_t last_seq_num;
    int max_window_seq; /* Used to store the max number of packets that can be inflight, since we can
                           have many more packets in our window */
    /* Free space reported by receiver in last control packet */
    uint16_t remote_window;

    /* TODO. Parameters used only by the client */
    struct window_slot window_client[WINDOW_SIZE];
    /* Base reception window from API perspective: seq_num for the next packet waiting in order */
    uint16_t recv_base;
    /* Base reader for API perspective: seq_num for the next packet that recv_data must copy in the user's buffer */
    uint16_t read_base;
    /* Maxmimum capacity for window client */
    int max_recv_slots;
};

/* ########## API that we expose to the application ########### */

/* Equivalent of listen. Ran by the server to waits for a connection from a
 * client. Returns a connection id. Blocking untill it receives a connection
 * request */
int wait4connect(uint32_t ip, uint16_t port);
/* Equivalent of connect. Used by the client to connect to a server. */
int setup_connection(uint32_t ip, uint16_t port);
/* Equivalent to recv. Blocking if there is no data to be written in buffer */
int recv_data(int connectionid, char *buffer, int len);
/* Equivalent to send. Used by the client to send a stream of bytes as segments */
int send_data(int conn_id, char *buffer, int len);
/* Used to initialize your protocol on the receiver side. */
void init_receiver(int recv_buffer_bytes);
/* Used to initialize your protocol on the sender side */
void init_sender(int speed, int delay);

/* ######### Internal API used by sender and receiver ########### */
int recv_message_or_timeout(char *buff, size_t len, int *conn_id);
