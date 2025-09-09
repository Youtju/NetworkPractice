#include "tju_tcp.h"

// 生成序列号
static uint32_t base_seq = 0;
static pthread_mutex_t seq_lock = PTHREAD_MUTEX_INITIALIZER;

uint32_t generate_seq(){
    pthread_mutex_lock(&seq_lock);
    if(base_seq == 0){
        srand(time(NULL));
        base_seq = (rand()<<16)|rand();
    }
    uint32_t seq_num = base_seq++;
    pthread_mutex_unlock(&seq_lock);
    return seq_num;
}
uint16_t find_free_port(){
    uint16_t port = 1234 + rand() % 64511;
    if(is_port_free(port)) return port;
    return find_free_port();
}
bool is_port_free(uint16_t port){
    for(int i = 0; i < MAX_SOCK; i++){
        if(listen_socks[i] != NULL && listen_socks[i]->bind_addr.port == port) 
            return false;
        if(established_socks[i] != NULL && established_socks[i]->established_local_addr.port == port)
            return false;
    }
    return true;
}

// 重传队列
#define RETRANS_TIMEOUT 3000
typedef struct{
    char* pkt;
    int pkt_len;
    struct timeval send_time;
    int retrans_count;
} retrans_pkt_t;

retrans_pkt_t retrans_queue[MAX_SOCK];
pthread_mutex_t retrans_lock = PTHREAD_MUTEX_INITIALIZER;

// 超时重传线程
void* retrans_thread(void* arg){
    while(1){
        pthread_mutex_lock(&retrans_lock);
        for(int i = 0; i < MAX_SOCK; i++){
            if(retrans_queue[i].pkt != NULL){
                struct timeval now;
                gettimeofday(&now, NULL);
                if(now.tv_sec - retrans_queue[i].send_time.tv_sec > RETRANS_TIMEOUT){
                    retrans_queue[i].retrans_count++;
                    if(retrans_queue[i].retrans_count < 5){
                        sendToLayer3(retrans_queue[i].pkt, retrans_queue[i].pkt_len);
                        gettimeofday(&retrans_queue[i].send_time, NULL);
                        retrans_queue[i].retrans_count ++;
                    } else {
                        free(retrans_queue[i].pkt);
                        retrans_queue[i].pkt = NULL;
                        retrans_queue[i].pkt_len = 0;
                        retrans_queue[i].retrans_count = 0;
                    }
                }
            }
        }
        pthread_mutex_unlock(&retrans_lock);
    }
    return NULL;
}

void add_to_retrans_queue(int hashval, char* pkt, int pkt_len){
    pthread_mutex_lock(&retrans_lock);
    if(retrans_queue[hashval].pkt != NULL){
        free(retrans_queue[hashval].pkt);
    }
    retrans_queue[hashval].pkt = (char*)malloc(pkt_len);
    memcpy(retrans_queue[hashval].pkt, pkt, pkt_len);
    retrans_queue[hashval].pkt_len = pkt_len;
    retrans_queue[hashval].retrans_count = 0;
    gettimeofday(&retrans_queue[hashval].send_time, NULL);
    pthread_mutex_unlock(&retrans_lock);
}

void remove_from_retrans_queue(int hashval){
    pthread_mutex_lock(&retrans_lock);
    if(retrans_queue[hashval].pkt != NULL){
        free(retrans_queue[hashval].pkt);
        retrans_queue[hashval].pkt = NULL;
        retrans_queue[hashval].pkt_len = 0;
        retrans_queue[hashval].retrans_count = 0;
    }
    pthread_mutex_unlock(&retrans_lock);
}

// 挂起待连接队列
#define MAX_PENDING_CONN 10
tju_tcp_t* pending_conns[MAX_PENDING_CONN];
pthread_mutex_t pending_lock = PTHREAD_MUTEX_INITIALIZER;

// 添加连接到挂起队列
void add_to_pending_queue(tju_tcp_t* sock) {
    pthread_mutex_lock(&pending_lock);
    for (int i = 0; i < MAX_PENDING_CONN; i++) {
        if (pending_conns[i] == NULL) {
            pending_conns[i] = sock;
            break;
        }
    }
    pthread_cond_signal(&pending_cond);
    pthread_mutex_unlock(&pending_lock);
}

// 从队列中移除连接
tju_tcp_t* remove_from_pending_queue() {
    for (int i = 0; i < MAX_PENDING_CONN; i++) {
        if (pending_conns[i] != NULL) {
            tju_tcp_t* sock = pending_conns[i];
            pending_conns[i] = NULL;
            return sock;
        }
    }
    return NULL;
}

// 获取挂起连接数量
int get_pending_count() {
    int count = 0;
    for (int i = 0; i < MAX_PENDING_CONN; i++) {
        if (pending_conns[i] != NULL) count++;
    }
    return count;
}

pthread_cond_t pending_cond = PTHREAD_COND_INITIALIZER;
/*
创建 TCP socket 
初始化对应的结构体
设置初始状态为 CLOSED
*/
tju_tcp_t* tju_socket(){
    tju_tcp_t* sock = (tju_tcp_t*)malloc(sizeof(tju_tcp_t));
    sock->state = CLOSED;
    
    pthread_mutex_init(&(sock->send_lock), NULL);
    sock->sending_buf = NULL;
    sock->sending_len = 0;

    pthread_mutex_init(&(sock->recv_lock), NULL);
    sock->received_buf = NULL;
    sock->received_len = 0;
    
    if(pthread_cond_init(&sock->wait_cond, NULL) != 0){
        perror("ERROR condition variable not set\n");
        exit(-1);
    }

    sock->window.wnd_recv = NULL;
    sock->window.wnd_recv = NULL;
    sock->seq_num = generate_seq();
    sock->ack_num = 0;

    pthread_t retrans_thread_id;
    pthread_create(&retrans_thread_id, NULL, retrans_thread, NULL);

    return sock;
}

/*
绑定监听的地址 包括ip和端口
*/
int tju_bind(tju_tcp_t* sock, tju_sock_addr bind_addr){
    sock->bind_addr = bind_addr;
    return 0;
}

/*
被动打开 监听bind的地址和端口
设置socket的状态为LISTEN
注册该socket到内核的监听socket哈希表
*/
int tju_listen(tju_tcp_t* sock){
    sock->state = LISTEN;
    int hashval = cal_hash(sock->bind_addr.ip, sock->bind_addr.port, 0, 0);
    listen_socks[hashval] = sock;

    pthread_mutex_lock(&pending_lock);
    for(int i = 0; i < MAX_PENDING_CONN; i++) {
        pending_conns[i] = NULL;
    }
    pthread_mutex_unlock(&pending_lock);

    return 0;
}

/*
接受连接 
返回与客户端通信用的socket
这里返回的socket一定是已经完成3次握手建立了连接的socket
因为只要该函数返回, 用户就可以马上使用该socket进行send和recv
*/
tju_tcp_t* tju_accept(tju_tcp_t* listen_sock){

    pthread_mutex_lock(&pending_lock);
    
    while (get_pending_count() == 0) {
        // 等待条件变量，避免忙等待
        pthread_cond_wait(&pending_cond, &pending_lock);
    }
    
    // 查找ESTABLISHED状态的连接
    for(int i = 0; i < MAX_PENDING_CONN; i++) {
        if(pending_conns[i] != NULL && pending_conns[i]->state == ESTABLISHED) {
            tju_tcp_t* established_sock = pending_conns[i];
            pending_conns[i] = NULL;
            pthread_mutex_unlock(&pending_lock);
            
            // 添加到已建立连接哈希表
            int hashval = cal_hash(established_sock->established_local_addr.ip, 
                established_sock->established_local_addr.port,
                established_sock->established_remote_addr.ip,
                established_sock->established_remote_addr.port);
            established_socks[hashval] = established_sock;
            
            return established_sock;
        }
    }
    
    pthread_mutex_unlock(&pending_lock);
    return NULL;
    // tju_tcp_t* new_conn = (tju_tcp_t*)malloc(sizeof(tju_tcp_t));
    // memcpy(new_conn, listen_sock, sizeof(tju_tcp_t));

    // tju_sock_addr local_addr, remote_addr;
    // /*
    //  这里涉及到TCP连接的建立
    //  正常来说应该是收到客户端发来的SYN报文
    //  从中拿到对端的IP和PORT
    //  换句话说 下面的处理流程其实不应该放在这里 应该在tju_handle_packet中
    // */ 
    // remote_addr.ip = inet_network("10.0.0.2");  //具体的IP地址
    // remote_addr.port = 5678;  //端口

    // local_addr.ip = listen_sock->bind_addr.ip;  //具体的IP地址
    // local_addr.port = listen_sock->bind_addr.port;  //端口

    // new_conn->established_local_addr = local_addr;
    // new_conn->established_remote_addr = remote_addr;

    // // 这里应该是经过三次握手后才能修改状态为ESTABLISHED
    // new_conn->state = ESTABLISHED;

    // // 将新的conn放到内核建立连接的socket哈希表中
    // int hashval = cal_hash(local_addr.ip, local_addr.port, remote_addr.ip, remote_addr.port);
    // established_socks[hashval] = new_conn;

    // // 如果new_conn的创建过程放到了tju_handle_packet中 那么accept怎么拿到这个new_conn呢
    // // 在linux中 每个listen socket都维护一个已经完成连接的socket队列
    // // 每次调用accept 实际上就是取出这个队列中的一个元素
    // // 队列为空,则阻塞 
    // return new_conn;
}


/*
连接到服务端
该函数以一个socket为参数
调用函数前, 该socket还未建立连接
函数正常返回后, 该socket一定是已经完成了3次握手, 建立了连接
因为只要该函数返回, 用户就可以马上使用该socket进行send和recv
*/
int tju_connect(tju_tcp_t* sock, tju_sock_addr target_addr){
    sock->established_local_addr.port = find_free_port();
    sock->established_remote_addr = target_addr;
    sock->state = SYN_SENT;

    uint32_t seq_num = generate_seq();
    sock->seq = seq_num;

    char* syn_packet = create_packet_buf(sock->established_local_addr.port, sock->established_remote_addr.port, seq_num, 0, 
              DEFAULT_HEADER_LEN, DEFAULT_HEADER_LEN, NO_FLAG, 1, 0, NULL, 0);
    int hashval = cal_hash(sock->established_local_addr.ip, sock->established_local_addr.port, sock->established_remote_addr.ip, sock->established_remote_addr.port);
    add_to_retrans_queue(hashval, syn_packet, DEFAULT_HEADER_LEN);
    sendToLayer3(syn_packet, DEFAULT_HEADER_LEN);
    free(syn_packet);

    struct timeval start,now;
    gettimeofday(&start, NULL);
    while(sock->state != ESTABLISHED){
        gettimeofday(&now, NULL);
        if(now.tv_sec - start.tv_sec > 10){
            sock->state = CLOSED;
            remove_from_retrans_queue(hashval);
            printf("connect timeout\n");
            return -1;
        }
        sleep(1);
    }
    remove_from_retrans_queue(hashval);

    return 0;
    // tju_sock_addr local_addr;
    // local_addr.ip = inet_network("10.0.0.2");
    // local_addr.port = 5678; // 连接方进行connect连接的时候 内核中是随机分配一个可用的端口
    // sock->established_local_addr = local_addr;

    // // 这里也不能直接建立连接 需要经过三次握手
    // // 实际在linux中 connect调用后 会进入一个while循环
    // // 循环跳出的条件是socket的状态变为ESTABLISHED 表面看上去就是 正在连接中 阻塞
    // // 而状态的改变在别的地方进行 在我们这就是tju_handle_packet
    // sock->state = ESTABLISHED;

    // // 将建立了连接的socket放入内核 已建立连接哈希表中
    // int hashval = cal_hash(local_addr.ip, local_addr.port, target_addr.ip, target_addr.port);
    // established_socks[hashval] = sock;
    
}

int tju_send(tju_tcp_t* sock, const void *buffer, int len){
    // 这里当然不能直接简单地调用sendToLayer3
    char* data = malloc(len);
    memcpy(data, buffer, len);

    char* msg;
    uint32_t seq = 464;
    uint16_t plen = DEFAULT_HEADER_LEN + len;

    msg = create_packet_buf(sock->established_local_addr.port, sock->established_remote_addr.port, seq, 0, 
              DEFAULT_HEADER_LEN, plen, NO_FLAG, 1, 0, data, len);

    sendToLayer3(msg, plen);
    
    return 0;
}
int tju_recv(tju_tcp_t* sock, void *buffer, int len){
    while(sock->received_len<=0){
        // 阻塞
    }

    while(pthread_mutex_lock(&(sock->recv_lock)) != 0); // 加锁

    int read_len = 0;
    if (sock->received_len >= len){ // 从中读取len长度的数据
        read_len = len;
    }else{
        read_len = sock->received_len; // 读取sock->received_len长度的数据(全读出来)
    }

    memcpy(buffer, sock->received_buf, read_len);

    if(read_len < sock->received_len) { // 还剩下一些
        char* new_buf = malloc(sock->received_len - read_len);
        memcpy(new_buf, sock->received_buf + read_len, sock->received_len - read_len);
        free(sock->received_buf);
        sock->received_len -= read_len;
        sock->received_buf = new_buf;
    }else{
        free(sock->received_buf);
        sock->received_buf = NULL;
        sock->received_len = 0;
    }
    pthread_mutex_unlock(&(sock->recv_lock)); // 解锁

    return 0;
}

int tju_handle_packet(tju_tcp_t* sock, char* pkt){
    uint16_t src_port = get_src(pkt);
    uint16_t dst_port = get_dst(pkt);
    uint32_t seq = get_seq(pkt);
    uint32_t ack = get_ack(pkt);
    uint8_t flag = get_flag(pkt);
    uint32_t data_len = get_plen(pkt) - DEFAULT_HEADER_LEN;

    // 收到syn包
    switch(sock->state){
        case LISTEN:
            if(flag == SYN_FLAG){
                tju_tcp_t* new_sock = tju_socket();
                memcpy(new_sock, sock, sizeof(tju_tcp_t));
                new_sock->state = SYN_RECV;
                new_sock->ack_num = seq + 1;
                new_sock->seq_num = generate_seq();
                new_sock->established_remote_addr.ip = inet_network("172.17.0.2");
                new_sock->established_local_addr.ip = sock->bind_addr.ip;
                new_sock->established_remote_addr.port = src_port;
                new_sock->established_local_addr.port = find_free_port();

                char* syn_ack_packet = create_packet_buf(new_sock->established_local_addr.port, new_sock->established_remote_addr.port, new_sock->seq_num, new_sock->ack_num, 
                                DEFAULT_HEADER_LEN, DEFAULT_HEADER_LEN, ACK_FLAG | SYN_FLAG, 1, 0, NULL, 0);
                sendToLayer3(syn_ack_packet, DEFAULT_HEADER_LEN);
                free(syn_ack_packet);

                add_to_pending_queue(new_sock);
            }
            break;
        case SYN_SENT:
            if(flag == (SYN_FLAG | ACK_FLAG)){
                sock->state = ESTABLISHED;
                sock->ack_num = seq + 1;

                char* ack_packet = create_packet_buf(sock->established_local_addr.port, sock->established_remote_addr.port, sock->seq_num, sock->ack_num, 
                            DEFAULT_HEADER_LEN, DEFAULT_HEADER_LEN, ACK_FLAG, 1, 0, NULL, 0);
                sendToLayer3(ack_packet, DEFAULT_HEADER_LEN);
                free(ack_packet);
                // 收到syn_ack包 回复ack包
                // sock->state = SYN_RECV;
                // uint32_t ack_num = seq + 1;
                // uint32_t seq_num = generate_seq();
                // char* ack_packet = create_packet_buf(sock->established_local_addr.port, sock->established_remote_addr.port, seq_num, ack_num, 
                //             DEFAULT_HEADER_LEN, DEFAULT_HEADER_LEN, ACK_FLAG&SYN_FLAG, 1, 0, NULL, 0);
                // int hashval = cal_hash(sock->established_remote_addr.ip, sock->established_remote_addr.port, sock->established_local_addr.ip, sock->established_local_addr.port);
                // add_to_retrans_queue(hashval, ack_packet, DEFAULT_HEADER_LEN);
                // sendToLayer3(ack_packet, DEFAULT_HEADER_LEN);
                // free(ack_packet);

                // struct timeval start,now;
                // gettimeofday(&start, NULL);
                // while(sock->state != ESTABLISHED){
                //     gettimeofday(&now, NULL);
                //     if(now.tv_sec - start.tv_sec > 10){
                //         sock->state = CLOSED;
                //         remove_from_retrans_queue(hashval);
                //         printf("connect timeout\n");
                //         return -1;
                //     }
                //     sleep(1);
                // }
                // remove_from_retrans_queue(hashval);
            }
            break;
        case SYN_RECV:
            if(flag == ACK_FLAG){
                sock->state = ESTABLISHED;
                // sock->state = ESTABLISHED;
                // uint32_t ack_num = seq + 1;
                // uint32_t seq_num = generate_seq();
                // char* ack_packet = create_packet_buf(sock->established_local_addr.port, sock->established_remote_addr.port, seq_num, ack_num, 
                //             DEFAULT_HEADER_LEN, DEFAULT_HEADER_LEN, ACK_FLAG, 1, 0, NULL, 0);
                // int hashval = cal_hash(sock->established_remote_addr.ip, sock->established_remote_addr.port, sock->established_local_addr.ip, sock->established_local_addr.port);
                // add_to_retrans_queue(hashval, ack_packet, DEFAULT_HEADER_LEN);
                // sendToLayer3(ack_packet, DEFAULT_HEADER_LEN);
                // free(ack_packet);
            }
            break;
    }
    // // 把收到的数据放到接受缓冲区
    // while(pthread_mutex_lock(&(sock->recv_lock)) != 0); // 加锁

    // if(sock->received_buf == NULL){
    //     sock->received_buf = malloc(data_len);
    // }else {
    //     sock->received_buf = realloc(sock->received_buf, sock->received_len + data_len);
    // }
    // memcpy(sock->received_buf + sock->received_len, pkt + DEFAULT_HEADER_LEN, data_len);
    // sock->received_len += data_len;

    // pthread_mutex_unlock(&(sock->recv_lock)); // 解锁

    return 0;
}

int tju_close (tju_tcp_t* sock){
    return 0;
}