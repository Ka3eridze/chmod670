
#define _POSIX_C_SOURCE 200809L

#include "protocol.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define ID_MAX_LEN 63
#define OUTPUT_CHUNK 4096

typedef enum {
    CMD_SUBMIT,
    CMD_STATUS,
    CMD_CANCEL,
    CMD_FETCH
} Command;

static void print_usage(const char *program)
{
    fprintf(stderr,
        "Usage:\n"
        "  %s <host> <port> submit \"<command>\" <timeout> [priority]\n"
        "  %s <host> <port> status <id>\n"
        "  %s <host> <port> cancel <id>\n"
        "  %s <host> <port> fetch <id>\n",
        program, program, program, program);
}

static int parse_long(const char *text, long min,
                      long max, long *value)
{
    char *end = NULL;
    errno = 0;

    long number = strtol(text, &end, 10);

    if (errno != 0 || end == text || *end != '\0' ||
        number < min || number > max) {
        return -1;
    }

    *value = number;
    return 0;
}

static int valid_id(const char *id)
{
    size_t len = strlen(id);

    if (len == 0 || len > ID_MAX_LEN)
        return 0;

    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)id[i];

        if (!isalnum(c) && c != '-' && c != '_')
            return 0;
    }

    return 1;
}

static int valid_command(const char *command)
{
    int non_space = 0;

    for (const unsigned char *p =
             (const unsigned char *)command; *p; p++) {

        if (*p == '\n' || *p == '\r')
            return 0;

        if (!isspace(*p))
            non_space = 1;
    }

    return non_space;
}

static int connect_server(const char *host, const char *port)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *p;
    int fd = -1;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, port, &hints, &addresses) != 0)
        return -1;

    for (p = addresses; p != NULL; p = p->ai_next) {

        fd = socket(p->ai_family,
                    p->ai_socktype,
                    p->ai_protocol);

        if (fd == -1)
            continue;

        if (connect(fd, p->ai_addr, p->ai_addrlen) == 0)
            break;

        close(fd);
        fd = -1;
    }

    freeaddrinfo(addresses);
    return fd;
}

static int prepare_request(
    int argc, char *argv[],
    Command *command,
    char *buffer, size_t capacity)
{
    if (argc < 5)
        return -1;

    const char *verb = argv[3];
    int length = -1;

    if (strcmp(verb, "submit") == 0) {

        if (argc != 6 && argc != 7)
            return -1;

        const char *shell_command = argv[4];
        long timeout;
        long priority = 0;

        if (!valid_command(shell_command))
            return -1;

        if (parse_long(argv[5], 1, INT_MAX,
                       &timeout) == -1)
            return -1;

        if (argc == 7 &&
            parse_long(argv[6], 0, 9,
                       &priority) == -1)
            return -1;

        *command = CMD_SUBMIT;

        length = snprintf(
            buffer, capacity,
            "SUBMIT %ld %ld %s\n",
            timeout, priority, shell_command
        );
    }
    else if (strcmp(verb, "status") == 0 ||
             strcmp(verb, "cancel") == 0 ||
             strcmp(verb, "fetch") == 0) {

        if (argc != 5 || !valid_id(argv[4]))
            return -1;

        const char *wire_verb;

        if (strcmp(verb, "status") == 0) {
            *command = CMD_STATUS;
            wire_verb = "STATUS";
        }
        else if (strcmp(verb, "cancel") == 0) {
            *command = CMD_CANCEL;
            wire_verb = "CANCEL";
        }
        else {
            *command = CMD_FETCH;
            wire_verb = "FETCH";
        }

        length = snprintf(
            buffer, capacity,
            "%s %s\n", wire_verb, argv[4]
        );
    }
    else {
        return -1;
    }

    if (length < 0 ||
        (size_t)length >= capacity ||
        length > PROTO_MAX_LINE) {
        return -1;
    }

    return length;
}

static int parse_output_length(const char *text,
                               size_t *length)
{
    if (*text == '\0')
        return -1;

    for (const char *p = text; *p; p++) {
        if (*p < '0' || *p > '9')
            return -1;
    }

    errno = 0;
    char *end = NULL;
    unsigned long long value = strtoull(text, &end, 10);

    if (errno == ERANGE || end == text ||
        *end != '\0' || value > SIZE_MAX)
        return -1;

    *length = (size_t)value;
    return 0;
}

static int write_stdout(const void *buffer, size_t length)
{
    const char *data = buffer;
    size_t written = 0;

    while (written < length) {
        ssize_t n = write(STDOUT_FILENO,
                          data + written,
                          length - written);

        if (n < 0 && errno == EINTR)
            continue;

        if (n <= 0)
            return -1;

        written += (size_t)n;
    }

    return 0;
}

static int receive_output(int fd, size_t length)
{
    char buffer[OUTPUT_CHUNK];

    while (length > 0) {
        size_t chunk = length;

        if (chunk > sizeof(buffer))
            chunk = sizeof(buffer);

        if (proto_read_exact(fd, buffer, chunk) == -1) {
            fprintf(stderr,
                    "client: failed to read output\n");
            return 1;
        }

        if (write_stdout(buffer, chunk) == -1) {
            perror("client: stdout");
            return 1;
        }

        length -= chunk;
    }

    return 0;
}

static int unexpected_response(void)
{
    fprintf(stderr,
            "client: unexpected server response\n");
    return 1;
}

static int handle_response(int fd, Command command,
                           const char *requested_id)
{
    char line[PROTO_MAX_LINE + 1];

    if (proto_read_line(fd, line, sizeof(line)) < 0) {
        fprintf(stderr,
                "client: failed to read server response\n");
        return 1;
    }

    /* Unknown job: applies to STATUS, CANCEL and FETCH. */
    if (strncmp(line, "ERR UNKNOWN ", 12) == 0) {
        const char *id = line + 12;

        if (!valid_id(id))
            return unexpected_response();

        printf("%s UNKNOWN\n", id);
        return 2;
    }

    /* FETCH requested before job completion. */
    if (strncmp(line, "ERR NOT_FINISHED ", 17) == 0) {
        const char *id = line + 17;

        if (!valid_id(id))
            return unexpected_response();

        fprintf(stderr, "%s NOT FINISHED\n", id);
        return 1;
    }

    if (strcmp(line, "ERR BAD_REQUEST") == 0 ||
        strcmp(line, "ERR INTERNAL") == 0) {
        fprintf(stderr, "client: %s\n", line);
        return 1;
    }

    switch (command) {

    case CMD_SUBMIT:
        if (strncmp(line, "OK ", 3) != 0 ||
            !valid_id(line + 3))
            return unexpected_response();

        printf("%s\n", line + 3);
        return 0;

    case CMD_STATUS: {
        if (strncmp(line, "STATE ", 6) != 0)
            return unexpected_response();

        const char *payload = line + 6;
        const char *space = strchr(payload, ' ');

        if (space == NULL || space == payload ||
            space[1] == '\0')
            return unexpected_response();

        size_t id_len = (size_t)(space - payload);

        if (id_len > ID_MAX_LEN)
            return unexpected_response();

        char id[ID_MAX_LEN + 1];

        memcpy(id, payload, id_len);
        id[id_len] = '\0';

        if (!valid_id(id) ||
            strcmp(id, requested_id) != 0)
            return unexpected_response();

        printf("%s %s\n", id, space + 1);
        return 0;
    }

    case CMD_CANCEL:
        if (strncmp(line, "CANCELLED ", 10) == 0) {
            const char *id = line + 10;

            if (!valid_id(id) ||
                strcmp(id, requested_id) != 0)
                return unexpected_response();

            printf("%s CANCELLED\n", id);
            return 0;
        }

        if (strncmp(line, "ALREADY_FINISHED ", 17) == 0) {
            const char *id = line + 17;

            if (!valid_id(id) ||
                strcmp(id, requested_id) != 0)
                return unexpected_response();

            printf("%s ALREADY FINISHED\n", id);
            return 1;
        }

        return unexpected_response();

    case CMD_FETCH:
        if (strncmp(line, "DATA ", 5) != 0)
            return unexpected_response();

        size_t length;

        if (parse_output_length(line + 5, &length) == -1)
            return unexpected_response();

        return receive_output(fd, length);
    }

    return unexpected_response();
}

int main(int argc, char *argv[])
{
    char request[PROTO_MAX_LINE + 1];
    Command command;

    int request_length = prepare_request(
        argc, argv, &command,
        request, sizeof(request)
    );

    if (request_length < 0) {
        print_usage(argv[0]);
        return 1;
    }

    const char *host = argv[1];
    const char *port = argv[2];

    int fd = connect_server(host, port);

    if (fd == -1) {
        fprintf(stderr,
                "client: cannot connect to %s:%s\n",
                host, port);
        return 3;
    }

    if (proto_send_all(fd, request,
                       (size_t)request_length)
        != (ssize_t)request_length) {

        fprintf(stderr,
                "client: failed to send request\n");

        close(fd);
        return 1;
    }

    const char *requested_id =
        command == CMD_SUBMIT ? NULL : argv[4];

    int result = handle_response(
        fd, command, requested_id
    );

    close(fd);
    return result;
}
