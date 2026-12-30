#include <inttypes.h>
#include <stdio.h>
extern int32_t atto_mini_eval(int64_t, int64_t, int64_t *);
int main(void) {
    int64_t balance, delta, result;
    if (scanf("%"SCNd64" %"SCNd64, &balance, &delta) != 2) return 2;
    if (atto_mini_eval(balance, delta, &result) != 0) return 3;
    printf("%"PRId64"\n", result);
    return 0;
}
