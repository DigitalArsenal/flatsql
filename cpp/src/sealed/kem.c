/* ML-KEM-768 and SHA3-256 from vendor/mlkem-native, in one compilation unit. */
#define MLK_CONFIG_FILE "mlkem_config.h"
#include "mlkem_native.c"

void flatsql_sha3_256(uint8_t out[32], const uint8_t* in, size_t n);
void flatsql_sha3_256(uint8_t out[32], const uint8_t* in, size_t n) { flatsql_mlkem_sha3_256(out, in, n); }
