#include "../include/shm_utils.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/stat.h>
#include <signal.h>
#include <time.h>
#include <errno.h>
#include <libgen.h>

#define MAX_CLIENTS 100

#define COLOR_GREEN "\033[32m"
#define COLOR_RESET "\033[0m"

ClientInfo clients[MAX_CLIENTS];
int clientCount = 0;

pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;
SharedMemory *shm = NULL;
int shm_fd = -1;

volatile int server_running = 1;

/* ============================================================
   Find client by username
   ============================================================ */
ClientInfo *find_client_by_name(const char *username)
{
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < clientCount; i++)
    {
        if (strcmp(clients[i].username, username) == 0)
        {
            pthread_mutex_unlock(&clients_mutex);
            return &clients[i];
        }
    }
    pthread_mutex_unlock(&clients_mutex);
    return NULL;
}

/* ============================================================ */
void remove_client(int client_id, const char *username)
{
    pthread_mutex_lock(&clients_mutex);

    for (int i = 0; i < clientCount; i++)
    {
        if (clients[i].client_id == client_id)
        {
            log_event("[SLOT] User '%s' disconnected (slot=%d)", username, client_id);

            reset_client_slot(shm, client_id);

            for (int j = i; j < clientCount - 1; j++)
                clients[j] = clients[j + 1];

            clientCount--;
            break;
        }
    }

    pthread_mutex_unlock(&clients_mutex);
}

/* ============================================================ */
int check_login(const char *username, const char *password)
{
    for (int i = 0; i < userCount; i++)
    {
        if (strcmp(users[i].username, username) == 0 &&
            strcmp(users[i].password, password) == 0)
            return 1;
    }
    return 0;
}

/* ============================================================
   Broadcast message
   ============================================================ */
void broadcast(const char *sender, const char *msg)
{
    char ts[32];
    get_timestamp_iso(ts, sizeof(ts));

    char buffer[BUFFER_SIZE];
    snprintf(buffer, sizeof(buffer), "%s [%s -> all] %s\n", ts, sender, msg);

    pthread_mutex_lock(&clients_mutex);

    for (int i = 0; i < clientCount; i++)
        write_to_client(shm, clients[i].client_id, buffer);

    pthread_mutex_unlock(&clients_mutex);

    log_event("[IPC][DISPATCH] Broadcast from %s: %s", sender, msg);
}

/* ============================================================
   Private message
   ============================================================ */
void send_private(const char *sender, const char *target, const char *msg)
{
    ClientInfo *receiver = find_client_by_name(target);
    char ts[32];
    char buffer[BUFFER_SIZE];

    get_timestamp_iso(ts, sizeof(ts));

    if (receiver)
    {
        snprintf(buffer, sizeof(buffer), "%s [private %s -> %s] %s\n",
                 ts, sender, target, msg);

        write_to_client(shm, receiver->client_id, buffer);
        save_conversation(sender, target, msg, 0);

        log_event("[IPC][DISPATCH] Private %s -> %s: %s", sender, target, msg);
    }
    else
    {
        snprintf(buffer, sizeof(buffer), "%s User %s not found.\n", ts, target);

        ClientInfo *c = find_client_by_name(sender);
        if (c)
            write_to_client(shm, c->client_id, buffer);

        log_event("[IPC][DISPATCH][ERROR] Private %s -> %s failed: user not online",
                  sender, target);
    }
}

/* ============================================================
   Group message
   ============================================================ */
void send_group_message(const char *sender, const char *groupId, const char *msg)
{
    char ts[32];
    get_timestamp_iso(ts, sizeof(ts));

    char buffer[BUFFER_SIZE];
    snprintf(buffer, sizeof(buffer), "%s [%s @ %s] %s\n",
             ts, sender, groupId, msg);

    pthread_mutex_lock(&clients_mutex);

    for (int i = 0; i < clientCount; i++)
    {
        if (is_user_in_group(groupId, clients[i].username))
            write_to_client(shm, clients[i].client_id, buffer);
    }

    pthread_mutex_unlock(&clients_mutex);
    save_conversation(sender, groupId, msg, 1);

    log_event("[IPC][DISPATCH] Group %s -> %s: %s", sender, groupId, msg);
}

/* ============================================================
   Server menu
   ============================================================ */
void show_menu(int client_id)
{
    const char *menu =
        "Commands:\n"
        "  /users                : Show online users\n"
        "  /groups               : Show your groups\n"
        "  /u <user> <msg>       : Send a private message\n"
        "  /g <group> <msg>      : Send a group message\n"
        "  /ufile <user> <file>  : Send a file to a user\n"
        "  /gfile <group> <file> : Send a file to a group\n"
        "  /uh <user>            : Enter chat mode with a user\n"
        "  /gh <group>           : Enter chat mode with a group\n"
        "  /exit                 : Leave chat mode or logout\n";

    write_to_client(shm, client_id, menu);
}

/* ============================================================ */
void show_users(int client_id)
{
    char buffer[BUFFER_SIZE] = "Online users:\n";

    pthread_mutex_lock(&clients_mutex);

    for (int i = 0; i < clientCount; i++)
    {
        strcat(buffer, clients[i].username);
        strcat(buffer, "\n");
    }

    pthread_mutex_unlock(&clients_mutex);

    write_to_client(shm, client_id, buffer);
}

/* ============================================================ */
void show_groups_for_user(int client_id, const char *username)
{
    char buffer[BUFFER_SIZE] = "Your groups:\n";
    int found = 0;

    for (int i = 0; i < groupCount; i++)
    {
        if (is_user_in_group(groups[i].groupId, username))
        {
            strcat(buffer, groups[i].groupId);
            strcat(buffer, " - ");
            strcat(buffer, groups[i].groupName);
            strcat(buffer, "\n");
            found = 1;
        }
    }

    if (!found)
        strcat(buffer, "None\n");

    write_to_client(shm, client_id, buffer);
}

/* ============================================================
   File send to user
   ============================================================ */
void handle_file_send(int sender_id, const char *sender,
                      const char *target, const char *filepath)
{
    if (access(filepath, F_OK) != 0)
    {
        char buffer[BUFFER_SIZE];
        char ts[32];

        get_timestamp_iso(ts, sizeof(ts));
        snprintf(buffer, sizeof(buffer),
                 "%s File not found: %s\n", ts, filepath);
        write_to_client(shm, sender_id, buffer);

        log_event("[FILE][ERROR] %s -> %s, file not found: %s",
                  sender, target, filepath);
        return;
    }

    ClientInfo *receiver = find_client_by_name(target);

    if (!receiver)
    {
        char buffer[BUFFER_SIZE];
        char ts[32];

        get_timestamp_iso(ts, sizeof(ts));
        snprintf(buffer, sizeof(buffer),
                 "%s User %s not online\n", ts, target);
        write_to_client(shm, sender_id, buffer);

        log_event("[FILE][ERROR] %s -> %s, user not online", sender, target);
        return;
    }

    const char *base = strrchr(filepath, '/');
    base = base ? base + 1 : filepath;

    char notify[BUFFER_SIZE];
    snprintf(notify, sizeof(notify),
             "Incoming file from %s: %s\n", sender, base);
    write_to_client(shm, receiver->client_id, notify);

    int result = send_file_to_client(shm, receiver->client_id, filepath, sender);

    char buffer[BUFFER_SIZE];
    char ts[32];

    get_timestamp_iso(ts, sizeof(ts));

    if (result > 0)
    {
        snprintf(buffer, sizeof(buffer),
                 "%s " COLOR_GREEN "File sent successfully (%d bytes)" COLOR_RESET "\n",
                 ts, result);
        write_to_client(shm, sender_id, buffer);

        snprintf(buffer, sizeof(buffer),
                 "%s " COLOR_GREEN "File saved to downloads/%s_%s" COLOR_RESET "\n",
                 ts, sender, base);
        write_to_client(shm, receiver->client_id, buffer);

        char logmsg[256];
        snprintf(logmsg, sizeof(logmsg), "File transfer %s (%d bytes)", base, result);
        save_conversation(sender, target, logmsg, 0);

        log_event("[FILE][OK] %s -> %s, file=%s, bytes=%d",
                  sender, target, base, result);
    }
    else
    {
        snprintf(buffer, sizeof(buffer),
                 "%s File transfer failed\n", ts);
        write_to_client(shm, sender_id, buffer);

        log_event("[FILE][ERROR] %s -> %s, transfer failed: %s",
                  sender, target, filepath);
    }
}

/* ============================================================
   File send to group
   ============================================================ */
void handle_group_file_send(int sender_id, const char *sender,
                            const char *groupId, const char *filepath)
{
    if (!is_user_in_group(groupId, sender))
    {
        char buffer[128];
        snprintf(buffer, sizeof(buffer),
                 "You are not in group %s\n", groupId);
        write_to_client(shm, sender_id, buffer);

        log_event("[FILE][ERROR] %s tries send to group %s but not member",
                  sender, groupId);
        return;
    }

    if (access(filepath, F_OK) != 0)
    {
        char buffer[128];
        snprintf(buffer, sizeof(buffer),
                 "File not found: %s\n", filepath);
        write_to_client(shm, sender_id, buffer);

        log_event("[FILE][ERROR] %s -> group %s, file not found: %s",
                  sender, groupId, filepath);
        return;
    }

    const char *base = strrchr(filepath, '/');
    base = base ? base + 1 : filepath;

    pthread_mutex_lock(&clients_mutex);

    for (int i = 0; i < clientCount; i++)
    {
        if (!is_user_in_group(groupId, clients[i].username))
            continue;

        if (strcmp(clients[i].username, sender) == 0)
            continue;

        char notify[BUFFER_SIZE];
        snprintf(notify, sizeof(notify),
                 "Incoming group file from %s: %s\n", sender, base);
        write_to_client(shm, clients[i].client_id, notify);

        int result = send_file_to_client(shm, clients[i].client_id, filepath, sender);

        if (result > 0)
        {
            char ts[32];
            char buf2[BUFFER_SIZE];
            get_timestamp_iso(ts, sizeof(ts));
            snprintf(buf2, sizeof(buf2),
                     "%s " COLOR_GREEN "File saved to downloads/%s_%s" COLOR_RESET "\n",
                     ts, sender, base);
            write_to_client(shm, clients[i].client_id, buf2);

            log_event("[FILE][GROUP][OK] %s -> %s(%s), bytes=%d",
                      sender, groupId, clients[i].username, result);
        }
        else
        {
            log_event("[FILE][GROUP][ERROR] %s -> %s(%s), transfer failed: %s",
                      sender, groupId, clients[i].username, filepath);
        }
    }

    pthread_mutex_unlock(&clients_mutex);

    save_conversation(sender, groupId, "File sent to group", 1);

    char ts[32];
    char buffer[BUFFER_SIZE];
    get_timestamp_iso(ts, sizeof(ts));
    snprintf(buffer, sizeof(buffer),
             "%s " COLOR_GREEN "Group file transfer finished" COLOR_RESET "\n", ts);
    write_to_client(shm, sender_id, buffer);

    log_event("[FILE][GROUP] Sender=%s, group=%s, file=%s finished",
              sender, groupId, filepath);
}

/* ============================================================
   Login handler
   ============================================================ */
int handle_login(int client_id, char *username_out)
{
    char buffer[BUFFER_SIZE];
    int timeout = 100;

    log_event("[AUTH] Waiting login on slot %d", client_id);

    while (timeout-- > 0)
    {
        int len = read_from_client(shm, client_id, buffer, BUFFER_SIZE);

        if (len > 0)
        {
            char username[32], password[32];

            if (sscanf(buffer, "%31[^:]:%31s", username, password) == 2)
            {
                log_event("[AUTH] Login request slot=%d, user=%s", client_id, username);

                if (!check_login(username, password))
                {
                    write_to_client(shm, client_id, "Invalid credentials\n");
                    reset_client_slot(shm, client_id);
                    log_event("[AUTH][FAIL] Invalid password for user=%s (slot=%d)",
                              username, client_id);
                    return 0;
                }

                if (find_client_by_name(username))
                {
                    write_to_client(shm, client_id, "Username already online\n");
                    reset_client_slot(shm, client_id);
                    log_event("[AUTH][FAIL] User=%s already online", username);
                    return 0;
                }

                strcpy(username_out, username);

                pthread_mutex_lock(&clients_mutex);

                strcpy(clients[clientCount].username, username);
                clients[clientCount].client_id = client_id;
                clients[clientCount].active = 1;
                clientCount++;

                pthread_mutex_unlock(&clients_mutex);

                mark_slot_authenticated(shm, client_id);

                write_to_client(shm, client_id,
                    COLOR_GREEN "Login OK" COLOR_RESET "\n");
                show_menu(client_id);

                log_event("[AUTH][OK] User=%s authenticated, slot=%d", username, client_id);

                return 1;
            }
        }

        usleep(100000);
    }

    write_to_client(shm, client_id, "Login timeout\n");
    reset_client_slot(shm, client_id);
    log_event("[AUTH][TIMEOUT] slot=%d", client_id);
    return 0;
}

/* ============================================================
   Message handler (all commands from client)
   ============================================================ */
void handle_message(int client_id, const char *username, const char *buffer)
{
    log_event("[IPC][DISPATCH] From user=%s (slot=%d): %s", username, client_id, buffer);

    /* file transfer to user */
    if (strncmp(buffer, "@sendfile ", 10) == 0)
    {
        char target[32], path[512];

        if (sscanf(buffer + 10, "%31s %511s", target, path) == 2)
            handle_file_send(client_id, username, target, path);
        else
            write_to_client(shm, client_id, "Usage: @sendfile user filepath\n");

        return;
    }

    /* file transfer to group */
    if (strncmp(buffer, "@sendgfile ", 11) == 0)
    {
        char group[32], path[512];

        if (sscanf(buffer + 11, "%31s %511s", group, path) == 2)
            handle_group_file_send(client_id, username, group, path);
        else
            write_to_client(shm, client_id, "Usage: @sendgfile group filepath\n");

        return;
    }

    /* logout */
    if (strncmp(buffer, "/exit", 5) == 0)
    {
        remove_client(client_id, username);
        return;
    }

    /* menu */
    if (strcmp(buffer, "/menu") == 0)
    {
        show_menu(client_id);
        return;
    }

    /* users */
    if (strcmp(buffer, "/users") == 0)
    {
        show_users(client_id);
        return;
    }

    /* groups */
    if (strcmp(buffer, "/groups") == 0)
    {
        show_groups_for_user(client_id, username);
        return;
    }

    /* /u <user> <msg> */
    if (strncmp(buffer, "/u ", 3) == 0)
    {
        char target[32], msg[BUFFER_SIZE];

        if (sscanf(buffer + 3, "%31s %[^\n]", target, msg) == 2)
            send_private(username, target, msg);
        else
            write_to_client(shm, client_id, "Usage: /u <user> <message>\n");

        return;
    }

    /* /g <group> <msg> */
    if (strncmp(buffer, "/g ", 3) == 0)
    {
        char group[32], msg[BUFFER_SIZE];

        if (sscanf(buffer + 3, "%31s %[^\n]", group, msg) == 2)
        {
            if (is_user_in_group(group, username))
                send_group_message(username, group, msg);
            else
                write_to_client(shm, client_id, "You are not in this group\n");
        }
        else
        {
            write_to_client(shm, client_id, "Usage: /g <group> <message>\n");
        }

        return;
    }

    /* history request */
    if (buffer[0] == '|')
    {
        char target[32];
        strncpy(target, buffer + 1, sizeof(target) - 1);
        target[sizeof(target)-1] = '\0';

        int isGroup = is_user_in_group(target, username);
        send_conversation_history_shm(shm, client_id, username, target, isGroup);

        return;
    }

    /* default broadcast */
    broadcast(username, buffer);
}

/* ============================================================
   Cleanup on SIGINT
   ============================================================ */
void cleanup(int sig)
{
    (void)sig;
    server_running = 0;

    log_event("[SERVER] Shutting down");

    if (shm)
    {
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            sem_destroy(&shm->clients[i].sem_client_write);
            sem_destroy(&shm->clients[i].sem_server_read);
            sem_destroy(&shm->clients[i].sem_server_write);
            sem_destroy(&shm->clients[i].sem_client_read);

            sem_destroy(&shm->clients[i].sem_file_chunk_ready);
            sem_destroy(&shm->clients[i].sem_file_chunk_read);

            pthread_mutex_destroy(&shm->clients[i].mutex);
        }

        pthread_mutex_destroy(&shm->global_mutex);

        cleanup_shm(shm_fd, shm);
        shm_unlink(SHM_NAME);
    }

    if (logFile)
        fclose(logFile);

    exit(0);
}

/* ============================================================
   MAIN
   ============================================================ */
int main()
{
    printf("Chat server starting...\n");

    signal(SIGINT, cleanup);
    signal(SIGTERM, cleanup);

    logFile = fopen("server_shm.log", "a");
    if (!logFile)
    {
        fprintf(stderr, "Could not open server log\n");
        exit(1);
    }

    mkdir("conversation", 0777);
    mkdir("downloads", 0777);

    load_users();
    load_groups();

    shm = init_shm(&shm_fd);
    if (!shm)
        exit(1);

    printf(COLOR_GREEN "Server ready.\n" COLOR_RESET);
    log_event("[SERVER] Ready and accepting clients");

    typedef struct
    {
        int authenticated;
        char username[32];
        time_t last_activity;
    }
    SlotInfo;

    SlotInfo slots[MAX_CLIENTS];
    memset(slots, 0, sizeof(slots));

    while (server_running)
    {
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            SlotState state;

            pthread_mutex_lock(&shm->clients[i].mutex);
            state = shm->clients[i].state;
            pthread_mutex_unlock(&shm->clients[i].mutex);

            /* new client connecting */
            if (state == SLOT_CONNECTING && !slots[i].authenticated)
            {
                char uname[32] = {0};

                if (handle_login(i, uname))
                {
                    slots[i].authenticated = 1;
                    strcpy(slots[i].username, uname);
                    slots[i].last_activity = time(NULL);
                    log_event("[SLOT] slot=%d user=%s logged in", i, uname);
                }
                else
                {
                    slots[i].authenticated = 0;
                }
            }
            /* authenticated client */
            else if (state == SLOT_AUTHENTICATED && slots[i].authenticated)
            {
                char buf[BUFFER_SIZE];
                int len = read_from_client(shm, i, buf, BUFFER_SIZE);

                if (len > 0)
                {
                    slots[i].last_activity = time(NULL);

                    if (strncmp(buf, "/exit", 5) == 0)
                    {
                        remove_client(i, slots[i].username);
                        slots[i].authenticated = 0;
                        continue;
                    }

                    handle_message(i, slots[i].username, buf);
                }
            }
            /* slot freed */
            else if (state == SLOT_FREE && slots[i].authenticated)
            {
                log_event("[SLOT] slot=%d freed (user=%s)", i, slots[i].username);
                slots[i].authenticated = 0;
                memset(slots[i].username, 0, 32);
            }
        }

        /* timeout inactive clients */
        time_t now = time(NULL);

        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            if (slots[i].authenticated &&
                now - slots[i].last_activity > 1800)
            {
                log_event("[SLOT][TIMEOUT] user=%s (slot=%d)", slots[i].username, i);
                write_to_client(shm, i, "Timeout\n");
                remove_client(i, slots[i].username);
                slots[i].authenticated = 0;
            }
        }

        usleep(50000);
    }

    cleanup(0);
    return 0;
}

