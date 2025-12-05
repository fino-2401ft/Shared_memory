#ifndef SHM_UTILS_H
#define SHM_UTILS_H

#include <stdio.h>
#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <string.h>
#include <unistd.h>

#define BUFFER_SIZE 1024
#define MAX_CLIENTS 100
#define SHM_NAME "/chat_shm"
#define FILE_CHUNK_SIZE 4096  /* 4KB file chunks */

/* User record */
typedef struct {
    char username[32];
    char password[32];
} User;

/* Group record */
typedef struct {
    char groupId[32];
    char groupName[64];
    char members[256];
} Group;

/* Online client tracking (server-side only) */
typedef struct {
    int client_id;
    char username[32];
    int active;
} ClientInfo;

/* Slot states */
typedef enum {
    SLOT_FREE = 0,
    SLOT_CONNECTING = 1,
    SLOT_AUTHENTICATED = 2
} SlotState;

/* File transfer metadata */
typedef struct {
    char filename[256];
    long filesize;
    long bytes_sent;
    int is_sending;
    char chunk_data[FILE_CHUNK_SIZE];
    int chunk_size;
} FileTransfer;

/* One client slot inside shared memory */
typedef struct {
    char client_to_server_buf[BUFFER_SIZE];
    char server_to_client_buf[BUFFER_SIZE];

    FileTransfer file_transfer;

    sem_t sem_client_write;
    sem_t sem_server_read;
    sem_t sem_server_write;
    sem_t sem_client_read;

    sem_t sem_file_chunk_ready; /* server signals chunk ready */
    sem_t sem_file_chunk_read;  /* client signals ready to receive next chunk */

    SlotState state;
    int in_use;

    pthread_mutex_t mutex;
} ClientSlot;

/* Shared memory layout */
typedef struct {
    ClientSlot clients[MAX_CLIENTS];
    pthread_mutex_t global_mutex;
} SharedMemory;

extern User users[100];
extern Group groups[50];
extern int userCount;
extern int groupCount;
extern FILE *logFile;
extern pthread_mutex_t file_mutex;

/* SHM core */
SharedMemory *init_shm(int *shm_fd);
SharedMemory *connect_shm(int *shm_fd);
void cleanup_shm(int shm_fd, SharedMemory *shm);
int find_free_client_slot(SharedMemory *shm);
void reset_client_slot(SharedMemory *shm, int client_id);
int mark_slot_authenticated(SharedMemory *shm, int client_id);

/* Message passing */
int write_to_server(SharedMemory *shm, int client_id, const char *msg);
int read_from_server(SharedMemory *shm, int client_id, char *buffer, int size);
int write_to_client(SharedMemory *shm, int client_id, const char *msg);
int read_from_client(SharedMemory *shm, int client_id, char *buffer, int size);

/* File transfer */
int send_file_to_client(SharedMemory *shm, int client_id, const char *filepath, const char *sender);
int receive_file_from_server(SharedMemory *shm, int client_id, const char *save_path);

/* User/group mgmt */
void load_users();
void load_groups();
void log_event(const char *fmt, ...);
int is_user_in_group(const char *groupId, const char *username);
void save_conversation(const char *sender, const char *target, const char *msg, int isGroup);
void send_conversation_history_shm(SharedMemory *shm, int client_id, const char *sender, const char *target, int isGroup);

/* Timestamp helper */
void get_timestamp_iso(char *buf, size_t size);

#endif

