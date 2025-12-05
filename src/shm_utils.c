#include "../include/shm_utils.h"
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <time.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include <fcntl.h>

User users[100];
Group groups[50];
int userCount = 0;
int groupCount = 0;

FILE *logFile = NULL;
pthread_mutex_t file_mutex = PTHREAD_MUTEX_INITIALIZER;

/* ============================================================
   Timestamp helper (ISO 8601)
   ============================================================ */
void get_timestamp_iso(char *buf, size_t size) {
    time_t now = time(NULL);
    struct tm t;

#if defined(_POSIX_THREAD_SAFE_FUNCTIONS)
    localtime_r(&now, &t);
#else
    struct tm *pt = localtime(&now);
    if (pt) t = *pt;
#endif

    strftime(buf, size, "[%Y-%m-%d %H:%M:%S]", &t);
}

/* ============================================================
   LOGGING
   ============================================================ */
void log_event(const char *fmt, ...) {
    if (!logFile) return;

    char ts[32];
    get_timestamp_iso(ts, sizeof(ts));

    va_list args;
    va_start(args, fmt);

    fprintf(logFile, "%s ", ts);
    vfprintf(logFile, fmt, args);
    fprintf(logFile, "\n");

    fflush(logFile);
    va_end(args);
}

/* ============================================================
   SHM INIT
   ============================================================ */
SharedMemory *init_shm(int *shm_fd) {
    shm_unlink(SHM_NAME);

    *shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0666);
    if (*shm_fd == -1) {
        fprintf(stderr, "ERROR: shm_open failed: %s\n", strerror(errno));
        return NULL;
    }

    if (ftruncate(*shm_fd, sizeof(SharedMemory)) == -1) {
        fprintf(stderr, "ERROR: ftruncate failed: %s\n", strerror(errno));
        close(*shm_fd);
        shm_unlink(SHM_NAME);
        return NULL;
    }

    SharedMemory *shm = mmap(
        NULL,
        sizeof(SharedMemory),
        PROT_READ | PROT_WRITE,
        MAP_SHARED,
        *shm_fd,
        0
    );

    if (shm == MAP_FAILED) {
        fprintf(stderr, "ERROR: mmap failed: %s\n", strerror(errno));
        close(*shm_fd);
        shm_unlink(SHM_NAME);
        return NULL;
    }

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shm->global_mutex, &attr);

    for (int i = 0; i < MAX_CLIENTS; i++) {
        memset(shm->clients[i].client_to_server_buf, 0, BUFFER_SIZE);
        memset(shm->clients[i].server_to_client_buf, 0, BUFFER_SIZE);
        memset(&shm->clients[i].file_transfer, 0, sizeof(FileTransfer));

        shm->clients[i].state = SLOT_FREE;
        shm->clients[i].in_use = 0;

        pthread_mutex_init(&shm->clients[i].mutex, &attr);

        sem_init(&shm->clients[i].sem_client_write, 1, 1);
        sem_init(&shm->clients[i].sem_server_read, 1, 0);
        sem_init(&shm->clients[i].sem_server_write, 1, 1);
        sem_init(&shm->clients[i].sem_client_read, 1, 0);

        sem_init(&shm->clients[i].sem_file_chunk_ready, 1, 0);
        sem_init(&shm->clients[i].sem_file_chunk_read, 1, 1);
    }

    pthread_mutexattr_destroy(&attr);
    log_event("[SERVER] Shared memory initialized");
    return shm;
}

/* ============================================================ */
SharedMemory *connect_shm(int *shm_fd) {
    *shm_fd = shm_open(SHM_NAME, O_RDWR, 0666);
    if (*shm_fd == -1) {
        fprintf(stderr, "ERROR: shm_open failed: %s\n", strerror(errno));
        return NULL;
    }

    SharedMemory *shm = mmap(
        NULL,
        sizeof(SharedMemory),
        PROT_READ | PROT_WRITE,
        MAP_SHARED,
        *shm_fd,
        0
    );

    if (shm == MAP_FAILED) {
        fprintf(stderr, "ERROR: mmap failed: %s\n", strerror(errno));
        close(*shm_fd);
        return NULL;
    }

    return shm;
}

/* ============================================================ */
void cleanup_shm(int shm_fd, SharedMemory *shm) {
    if (shm) munmap(shm, sizeof(SharedMemory));
    if (shm_fd >= 0) close(shm_fd);
}

/* ============================================================ */
int find_free_client_slot(SharedMemory *shm) {
    pthread_mutex_lock(&shm->global_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {

        pthread_mutex_lock(&shm->clients[i].mutex);

        if (shm->clients[i].state == SLOT_FREE) {
            shm->clients[i].state = SLOT_CONNECTING;
            shm->clients[i].in_use = 1;

            /* reset semaphores */
            sem_init(&shm->clients[i].sem_client_write, 1, 1);
            sem_init(&shm->clients[i].sem_server_read, 1, 0);
            sem_init(&shm->clients[i].sem_server_write, 1, 1);
            sem_init(&shm->clients[i].sem_client_read, 1, 0);
            sem_init(&shm->clients[i].sem_file_chunk_ready, 1, 0);
            sem_init(&shm->clients[i].sem_file_chunk_read, 1, 1);

            pthread_mutex_unlock(&shm->clients[i].mutex);
            pthread_mutex_unlock(&shm->global_mutex);

            log_event("[SLOT] Slot %d -> CONNECTING", i);
            return i;
        }

        pthread_mutex_unlock(&shm->clients[i].mutex);
    }
    pthread_mutex_unlock(&shm->global_mutex);
    return -1;
}

/* ============================================================ */
void reset_client_slot(SharedMemory *shm, int client_id) {
    if (client_id < 0 || client_id >= MAX_CLIENTS) return;

    pthread_mutex_lock(&shm->clients[client_id].mutex);

    shm->clients[client_id].state = SLOT_FREE;
    shm->clients[client_id].in_use = 0;

    memset(shm->clients[client_id].client_to_server_buf, 0, BUFFER_SIZE);
    memset(shm->clients[client_id].server_to_client_buf, 0, BUFFER_SIZE);
    memset(&shm->clients[client_id].file_transfer, 0, sizeof(FileTransfer));

    sem_init(&shm->clients[client_id].sem_client_write, 1, 1);
    sem_init(&shm->clients[client_id].sem_server_read, 1, 0);
    sem_init(&shm->clients[client_id].sem_server_write, 1, 1);
    sem_init(&shm->clients[client_id].sem_client_read, 1, 0);
    sem_init(&shm->clients[client_id].sem_file_chunk_read, 1, 1);
    sem_init(&shm->clients[client_id].sem_file_chunk_ready, 1, 0);

    pthread_mutex_unlock(&shm->clients[client_id].mutex);

    log_event("[SLOT] Slot %d reset -> FREE", client_id);
}

/* ============================================================ */
int mark_slot_authenticated(SharedMemory *shm, int client_id) {
    if (client_id < 0 || client_id >= MAX_CLIENTS) return -1;

    pthread_mutex_lock(&shm->clients[client_id].mutex);

    if (shm->clients[client_id].state == SLOT_CONNECTING) {
        shm->clients[client_id].state = SLOT_AUTHENTICATED;
        pthread_mutex_unlock(&shm->clients[client_id].mutex);
        log_event("[SLOT] Slot %d -> AUTHENTICATED", client_id);
        return 0;
    }

    pthread_mutex_unlock(&shm->clients[client_id].mutex);
    return -1;
}

/* ============================================================
   SERVER WRITE TO CLIENT
   ============================================================ */
int write_to_client(SharedMemory *shm, int client_id, const char *msg) {
    if (client_id < 0 || client_id >= MAX_CLIENTS) return -1;

    ClientSlot *slot = &shm->clients[client_id];

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 5;

    if (sem_timedwait(&slot->sem_server_write, &ts) != 0) return -1;

    strncpy(slot->server_to_client_buf, msg, BUFFER_SIZE - 1);
    slot->server_to_client_buf[BUFFER_SIZE - 1] = '\0';

    log_event("[IPC][WRITE] Server -> Client(%d): %s", client_id, msg);

    sem_post(&slot->sem_client_read);
    return (int)strlen(msg);
}

/* ============================================================
   CLIENT READS DATA FROM SERVER
   ============================================================ */
int read_from_server(SharedMemory *shm, int client_id, char *buffer, int size) {
    if (client_id < 0 || client_id >= MAX_CLIENTS) return -1;

    ClientSlot *slot = &shm->clients[client_id];

    if (sem_trywait(&slot->sem_client_read) != 0) return 0;

    strncpy(buffer, slot->server_to_client_buf, size - 1);
    buffer[size - 1] = '\0';
    int len = (int)strlen(buffer);

    memset(slot->server_to_client_buf, 0, BUFFER_SIZE);
    sem_post(&slot->sem_server_write);

    /* log from client side: logFile == NULL -> ignore */
    return len;
}

/* ============================================================
   CLIENT WRITES TO SERVER
   ============================================================ */
int write_to_server(SharedMemory *shm, int client_id, const char *msg) {
    if (client_id < 0 || client_id >= MAX_CLIENTS) return -1;

    ClientSlot *slot = &shm->clients[client_id];

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 5;

    if (sem_timedwait(&slot->sem_client_write, &ts) != 0) return -1;

    strncpy(slot->client_to_server_buf, msg, BUFFER_SIZE - 1);
    slot->client_to_server_buf[BUFFER_SIZE - 1] = '\0';

    /* log IPC write from client side (no logFile here, fine) */
    log_event("[IPC][WRITE] Client(%d) -> Server: %s", client_id, msg);

    sem_post(&slot->sem_server_read);
    return (int)strlen(msg);
}

/* ============================================================
   SERVER READS CLIENT MESSAGE
   ============================================================ */
int read_from_client(SharedMemory *shm, int client_id, char *buffer, int size) {
    if (client_id < 0 || client_id >= MAX_CLIENTS) return -1;

    ClientSlot *slot = &shm->clients[client_id];

    if (sem_trywait(&slot->sem_server_read) != 0) return 0;

    strncpy(buffer, slot->client_to_server_buf, size - 1);
    buffer[size - 1] = '\0';
    int len = (int)strlen(buffer);

    memset(slot->client_to_server_buf, 0, BUFFER_SIZE);
    sem_post(&slot->sem_client_write);

    log_event("[IPC][READ] Server <- Client(%d): %s", client_id, buffer);

    return len;
}

/* ============================================================
   FILE TRANSFER: SERVER TO CLIENT
   ============================================================ */
int send_file_to_client(SharedMemory *shm, int client_id, const char *filepath, const char *sender) {

    if (client_id < 0 || client_id >= MAX_CLIENTS) return -1;

    ClientSlot *slot = &shm->clients[client_id];

    FILE *f = fopen(filepath, "rb");
    if (!f) {
        log_event("[FILE][ERROR] Could not open file %s", filepath);
        return -1;
    }

    fseek(f, 0, SEEK_END);
    long filesize = ftell(f);
    fseek(f, 0, SEEK_SET);

    const char *filename = strrchr(filepath, '/');
    filename = filename ? filename + 1 : filepath;

    log_event("[FILE][START] Sender=%s -> Client(%d), file=%s, size=%ld",
              sender, client_id, filename, filesize);

    char meta[BUFFER_SIZE];
    snprintf(meta, sizeof(meta), "FILE_START:%s:%s:%ld", sender, filename, filesize);
    write_to_client(shm, client_id, meta);

    long total_sent = 0;
    char chunk[FILE_CHUNK_SIZE];

    while (total_sent < filesize) {

        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 15;

        if (sem_timedwait(&slot->sem_file_chunk_read, &ts) != 0) {
            log_event("[FILE][ERROR] Timeout waiting client to be ready (client=%d)", client_id);
            fclose(f);
            return -1;
        }

        size_t to_read = (filesize - total_sent > FILE_CHUNK_SIZE)
                         ? FILE_CHUNK_SIZE
                         : filesize - total_sent;

        size_t rd = fread(chunk, 1, to_read, f);
        if (rd == 0) {
            log_event("[FILE][ERROR] Read error on file %s", filepath);
            fclose(f);
            return -1;
        }

        pthread_mutex_lock(&slot->mutex);
        memcpy(slot->file_transfer.chunk_data, chunk, rd);
        slot->file_transfer.chunk_size = (int)rd;
        slot->file_transfer.bytes_sent = total_sent;
        slot->file_transfer.filesize = filesize;
        strncpy(slot->file_transfer.filename, filename, sizeof(slot->file_transfer.filename)-1);
        pthread_mutex_unlock(&slot->mutex);

        sem_post(&slot->sem_file_chunk_ready);

        total_sent += rd;
        log_event("[FILE][SEND] Client(%d) chunk progress: %ld/%ld bytes",
                  client_id, total_sent, filesize);
    }

    fclose(f);
    write_to_client(shm, client_id, "FILE_END");

    log_event("[FILE][END] Finished sending file %s to client(%d), total=%ld bytes",
              filename, client_id, total_sent);
    return total_sent;
}

/* ============================================================
   RECEIVE FILE (stub)
   ============================================================ */
int receive_file_from_server(SharedMemory *shm, int client_id, const char *save_path) {
    (void)shm;
    (void)client_id;
    (void)save_path;
    return 0;
}

/* ============================================================ */
void load_users() {
    FILE *f = fopen("./data/user.txt", "r");
    if (!f) {
        fprintf(stderr, "ERROR: Could not open data/user.txt\n");
        exit(1);
    }

    while (fscanf(f, "%31[^:]:%31s\n", users[userCount].username, users[userCount].password) == 2) {
        userCount++;
    }

    fclose(f);
    log_event("[SERVER] Loaded %d users", userCount);
}

/* ============================================================ */
void load_groups() {
    FILE *f = fopen("./data/group.txt", "r");
    if (!f) {
        fprintf(stderr, "ERROR: Could not open data/group.txt\n");
        exit(1);
    }

    while (fscanf(
        f,
        "%31[^:]:%63[^:]:%255[^\n]\n",
        groups[groupCount].groupId,
        groups[groupCount].groupName,
        groups[groupCount].members
    ) == 3)
    {
        groupCount++;
    }

    fclose(f);
    log_event("[SERVER] Loaded %d groups", groupCount);
}

/* ============================================================ */
int is_user_in_group(const char *groupId, const char *username) {
    for (int i = 0; i < groupCount; i++) {
        if (strcmp(groups[i].groupId, groupId) == 0) {
            char tmp[256];
            strcpy(tmp, groups[i].members);

            char *token = strtok(tmp, ",");
            while (token) {
                if (strcmp(token, username) == 0) return 1;
                token = strtok(NULL, ",");
            }
        }
    }
    return 0;
}

/* ============================================================ */
void save_conversation(const char *sender, const char *target, const char *msg, int isGroup) {

    pthread_mutex_lock(&file_mutex);

    char filename[256];

    if (isGroup) {
        snprintf(filename, sizeof(filename), "conversation/conversation_%s.txt", target);
    } else {
        const char *a = (strcmp(sender, target) < 0 ? sender : target);
        const char *b = (strcmp(sender, target) < 0 ? target : sender);
        snprintf(filename, sizeof(filename), "conversation/conversation_%s_%s.txt", a, b);
    }

    FILE *f = fopen(filename, "a");
    if (!f) {
        log_event("[SERVER][ERROR] Could not open conversation log %s", filename);
        pthread_mutex_unlock(&file_mutex);
        return;
    }

    char ts[32];
    get_timestamp_iso(ts, sizeof(ts));

    fprintf(f, "%s %s: %s\n", ts, sender, msg);
    fclose(f);

    pthread_mutex_unlock(&file_mutex);
}

/* ============================================================ */
void send_conversation_history_shm(
    SharedMemory *shm,
    int client_id,
    const char *sender,
    const char *target,
    int isGroup
) {
    pthread_mutex_lock(&file_mutex);

    char filename[256];

    if (isGroup) {
        snprintf(filename, sizeof(filename), "conversation/conversation_%s.txt", target);
    } else {
        const char *a = (strcmp(sender, target) < 0 ? sender : target);
        const char *b = (strcmp(sender, target) < 0 ? target : sender);
        snprintf(filename, sizeof(filename), "conversation/conversation_%s_%s.txt", a, b);
    }

    FILE *f = fopen(filename, "r");
    if (!f) {
        char out[128];
        snprintf(out, sizeof(out), "No history with %s.\n", target);
        write_to_client(shm, client_id, out);
        pthread_mutex_unlock(&file_mutex);
        log_event("[IPC][HISTORY] No history for %s with %s", sender, target);
        return;
    }

    char header[128];
    snprintf(header, sizeof(header), "History with %s:\n", target);
    write_to_client(shm, client_id, header);

    char line[512];

    while (fgets(line, sizeof(line), f)) {
        write_to_client(shm, client_id, line);
    }

    write_to_client(shm, client_id, "End of history.\n");

    fclose(f);
    pthread_mutex_unlock(&file_mutex);

    log_event("[IPC][HISTORY] Sent history of %s to %s (isGroup=%d)",
              target, sender, isGroup);
}

