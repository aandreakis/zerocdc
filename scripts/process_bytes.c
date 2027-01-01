// Read the kernel counters after the measured child exits, before reaping it.
#include <libproc.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    char *end;
    long pid = strtol(argv[1], &end, 10);
    if (*end || pid <= 0 || pid > INT_MAX) return 2;
    struct rusage_info_v4 info = {0};
    if (proc_pid_rusage((int)pid, RUSAGE_INFO_V4, (rusage_info_t *)&info) != 0) {
        perror("proc_pid_rusage");
        return 1;
    }
    printf("%llu %llu\n", info.ri_diskio_byteswritten, info.ri_logical_writes);
    return 0;
}
