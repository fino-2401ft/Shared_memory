CC = gcc
CFLAGS = -Wall -g -pthread
BINDIR = build
SRCDIR = src
INCLUDEDIR = include

all: $(BINDIR)/shm_server $(BINDIR)/shm_client

$(BINDIR)/shm_server: $(SRCDIR)/shm_server.c $(SRCDIR)/shm_utils.c
	@mkdir -p $(BINDIR)
	@mkdir -p conversation
	@mkdir -p received_files
	$(CC) $(CFLAGS) -I$(INCLUDEDIR) $^ -o $@ -lrt

$(BINDIR)/shm_client: $(SRCDIR)/shm_client.c $(SRCDIR)/shm_utils.c
	@mkdir -p $(BINDIR)
	$(CC) $(CFLAGS) -I$(INCLUDEDIR) $^ -o $@ -lrt

clean:
	rm -rf $(BINDIR)/*
	rm -f /dev/shm/chat_shm

clean-all:
	rm -rf $(BINDIR)/*
	rm -f /dev/shm/chat_shm
	rm -rf conversation/*
	rm -rf received_files/*

clean-files:
	rm -rf received_files/*

.PHONY: all clean clean-all clean-files