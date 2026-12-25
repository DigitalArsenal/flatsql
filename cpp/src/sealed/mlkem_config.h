// Configuration of vendor/mlkem-native (v1.0.0, unmodified) for ML-KEM-768,
// used only through the derandomized entry points: the host supplies every
// random byte, because the engine imports no random source.
#ifndef FLATSQL_MLKEM_CONFIG_H
#define FLATSQL_MLKEM_CONFIG_H
#define MLK_CONFIG_PARAMETER_SET 768
#define MLK_CONFIG_NAMESPACE_PREFIX flatsql_mlkem
#define MLK_CONFIG_INTERNAL_API_QUALIFIER static
#define MLK_CONFIG_CUSTOM_RANDOMBYTES
#if !defined(__ASSEMBLER__)
#include <stdint.h>
#include <stdlib.h>
#include "src/sys.h"
static MLK_INLINE void mlk_randombytes(uint8_t* p, size_t n) { (void)p; (void)n; abort(); }
#endif
#endif
