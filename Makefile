CC = gcc
CFLAGS = -Wall -Wextra

all: worker client

worker: src/worker.c src/job_runner.c src/job_runner.h
	$(CC) $(CFLAGS) -o worker src/worker.c src/job_runner.c

client: src/client.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -o client src/client.c src/protocol.c

clean:
	rm -f server worker client

reset:
	rm -rf jobs.log out

.PHONY: all clean reset
