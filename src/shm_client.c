#include "../include/shm_utils.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/stat.h>
#include <errno.h>

#define COLOR_GREEN "\033[32m"
#define COLOR_RESET "\033[0m"

SharedMemory *shm = NULL;
int shm_fd = -1;
int my_client_id = -1;
volatile int running = 1;

/* chat mode */
int chat_mode = 0;
int chat_is_group = 0;
char chat_target[32] = {0};

/* store username */
char g_username[32] = {0};

/* ------------------------------------------------------------ */
void print_menu()
{
    printf("\nCommands:\n");
    printf("  /users                : Show online users\n");
    printf("  /groups               : Show your groups\n");
    printf("  /u <user> <msg>       : Send private message\n");
    printf("  /g <group> <msg>      : Send group message\n");
    printf("  /ufile <user> <file>  : Send file to a user\n");
    printf("  /gfile <group> <file> : Send file to a group\n");
    printf("  /uh <user>            : Enter chat mode with a user\n");
    printf("  /gh <group>           : Enter chat mode with a group\n");
    printf("  /exit                 : Leave chat mode or logout\n");
    printf("\n");
}

/* ------------------------------------------------------------ */
void *recv_thread(void *arg)
{
    char buf[BUFFER_SIZE];
    char *pending = NULL;
    size_t pend_len = 0;

    mkdir("downloads", 0777);

    while (running)
    {
        int len = read_from_server(shm, my_client_id, buf, BUFFER_SIZE);
        if (len < 0)
        {
            printf("\n[CLIENT][ERROR] Connection lost.\n");
            running = 0;
            break;
        }

        if (len > 0)
        {
            /* FILE_START */
            if (strncmp(buf, "FILE_START:", 11) == 0)
            {
                char sender[64], filename[256];
                long filesize = 0;
                sscanf(buf, "FILE_START:%63[^:]:%255[^:]:%ld", sender, filename, &filesize);

                printf("\n[FILE][INFO] Receiving file from %s: %s (%ld bytes)\n",
                       sender, filename, filesize);

                char savepath[512];
                snprintf(savepath, sizeof(savepath),
                         "downloads/%s_%s", sender, filename);

                FILE *f = fopen(savepath, "wb");
                if (!f)
                {
                    printf("[FILE][ERROR] Could not create file: %s\n", savepath);
                    goto next_msg;
                }

                long received = 0;
                ClientSlot *slot = &shm->clients[my_client_id];

                while (received < filesize)
                {
                    sem_post(&slot->sem_file_chunk_read);

                    struct timespec ts;
                    clock_gettime(CLOCK_REALTIME, &ts);
                    ts.tv_sec += 15;

                    if (sem_timedwait(&slot->sem_file_chunk_ready, &ts) != 0)
                    {
                        printf("[FILE][ERROR] Timeout receiving file chunk.\n");
                        fclose(f);
                        goto next_msg;
                    }

                    pthread_mutex_lock(&slot->mutex);
                    int csize = slot->file_transfer.chunk_size;
                    if (csize <= 0 || csize > FILE_CHUNK_SIZE)
                    {
                        pthread_mutex_unlock(&slot->mutex);
                        printf("[FILE][ERROR] Invalid file chunk.\n");
                        fclose(f);
                        goto next_msg;
                    }

                    fwrite(slot->file_transfer.chunk_data, 1, csize, f);
                    pthread_mutex_unlock(&slot->mutex);

                    received += csize;
                    printf("\r[FILE][RECV] Chunk: %d bytes, total: %ld/%ld", csize, received, filesize);
                    fflush(stdout);
                }

                fclose(f);
                printf("\n" COLOR_GREEN "[FILE][OK] File saved: %s" COLOR_RESET "\n", savepath);

            next_msg:
                printf("\n> ");
                fflush(stdout);
                continue;
            }

            if (strcmp(buf, "FILE_END") == 0)
                continue;

            /* normal text output */
            pending = realloc(pending, pend_len + len + 1);
            memcpy(pending + pend_len, buf, len);
            pend_len += len;
            pending[pend_len] = '\0';

            if (strstr(pending, "\n") || pend_len < BUFFER_SIZE - 1)
            {
                printf("%s", pending);
                if (pending[pend_len - 1] != '\n')
                    printf("\n");

                /* log dòng này ở client để dễ thuyết trình */
               

                free(pending);
                pending = NULL;
                pend_len = 0;
            }
        }

        usleep(50000);
    }

    if (pending) free(pending);
    pthread_exit(NULL);
}

/* ------------------------------------------------------------ */
int main()
{
    printf("Chat client starting...\n");

    shm = connect_shm(&shm_fd);
    if (!shm)
    {
       
        return 1;
    }

    my_client_id = find_free_client_slot(shm);
    if (my_client_id < 0)
    {
     
        return 1;
    }

    printf(COLOR_GREEN "[CLIENT] Connected to server (slot %d)" COLOR_RESET "\n", my_client_id);

    char password[32], creds[64];

    printf("Username: ");
    if (scanf("%31s", g_username) != 1)
        return 1;

    printf("Password: ");
    if (scanf("%31s", password) != 1)
        return 1;

    getchar(); /* consume newline */

    snprintf(creds, sizeof(creds), "%s:%s", g_username, password);
 
    write_to_server(shm, my_client_id, creds);

    printf("Authenticating...\n");

    char resp[128];
    int ok = 0;

    for (int i = 0; i < 100; i++)
    {
        int len = read_from_server(shm, my_client_id, resp, sizeof(resp));

        if (len > 0)
        {
            resp[len] = '\0';

            if (strstr(resp, "Login OK"))
            {
                printf("%s", resp);
        
                ok = 1;
                break;
            }
            else if (strstr(resp, "Invalid") || strstr(resp, "already") || strstr(resp, "timeout"))
            {
                printf("%s", resp);
             
                return 1;
            }
            else
            {
                printf("%s", resp);
            }
        }
        usleep(100000);
    }

    if (!ok)
    {
        
        return 1;
    }


    pthread_t tid;
    pthread_create(&tid, NULL, recv_thread, NULL);
    pthread_detach(tid);

    char msg[BUFFER_SIZE];

    while (running)
    {
        printf("> ");
        fflush(stdout);

        if (!fgets(msg, sizeof(msg), stdin))
            break;

        msg[strcspn(msg, "\n")] = 0;

        char *start = msg;
        while (*start == ' ') start++;
        if (*start == '\0') continue;

        if (strcmp(start, "/exit") == 0)
        {
            if (chat_mode)
            {
                chat_mode = 0;
                chat_is_group = 0;
                chat_target[0] = '\0';
                printf(COLOR_GREEN "[CLIENT] Exited chat mode." COLOR_RESET "\n");
                continue;
            }
           
            write_to_server(shm, my_client_id, "/exit");
            running = 0;
            break;
        }

        if (strcmp(start, "/menu") == 0)
        {
            print_menu();
            continue;
        }

        /* enter chat mode */
        if (strncmp(start, "/uh ", 4) == 0)
        {
            if (sscanf(start + 4, "%31s", chat_target) == 1)
            {
                chat_mode = 1;
                chat_is_group = 0;
                printf(COLOR_GREEN "[CLIENT] Chat mode with user %s" COLOR_RESET "\n", chat_target);
            }
            else
            {
                printf("Usage: /uh <user>\n");
            }
            continue;
        }

        if (strncmp(start, "/gh ", 4) == 0)
        {
            if (sscanf(start + 4, "%31s", chat_target) == 1)
            {
                chat_mode = 1;
                chat_is_group = 1;
                printf(COLOR_GREEN "[CLIENT] Chat mode with group %s" COLOR_RESET "\n", chat_target);
            }
            else
            {
                printf("Usage: /gh <group>\n");
            }
            continue;
        }

        /* send file to user */
        if (strncmp(start, "/ufile ", 7) == 0)
        {
            char user[32], path[256];

            if (sscanf(start + 7, "%31s %255s", user, path) == 2)
            {
                char cmd[512];
                snprintf(cmd, sizeof(cmd),
                         "@sendfile %s %s", user, path);
               
                write_to_server(shm, my_client_id, cmd);
            }
            else
                printf("Usage: /ufile <user> <filepath>\n");

            continue;
        }

        /* send file to group */
        if (strncmp(start, "/gfile ", 7) == 0)
        {
            char group[32], path[256];

            if (sscanf(start + 7, "%31s %255s", group, path) == 2)
            {
                char cmd[512];
                snprintf(cmd, sizeof(cmd),
                         "@sendgfile %s %s", group, path);
               
                write_to_server(shm, my_client_id, cmd);
            }
            else
                printf("Usage: /gfile <group> <filepath>\n");

            continue;
        }

        /* automatic behavior in chat mode */
        if (chat_mode && start[0] != '/')
        {
            char wrap[BUFFER_SIZE];

            if (chat_is_group)
                snprintf(wrap, sizeof(wrap), "/g %s %s", chat_target, start);
            else
                snprintf(wrap, sizeof(wrap), "/u %s %s", chat_target, start);

            
            write_to_server(shm, my_client_id, wrap);
            continue;
        }

        /* send raw command to server */

        write_to_server(shm, my_client_id, start);
    }

    usleep(300000);
    reset_client_slot(shm, my_client_id);
    cleanup_shm(shm_fd, shm);


    return 0;
}

