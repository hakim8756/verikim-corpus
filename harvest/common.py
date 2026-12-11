"""Util bersama korpus VeriKim: tokenisasi persis mesin VeriKim + hash n-gram."""
import hashlib
import re

# Persis tokenizeWords VeriKim: lowercase, tanda baca ini -> spasi, split whitespace.
_PUNCT = re.compile(r"[“”\"‘’'«»()\[\]{}:;,.!?…—–-]")

def tokenize(text: str):
    return _PUNCT.sub(" ", text.lower()).split()

def token_hash(token: str) -> int:
    """Hash 64-bit stabil per token (blake2b). Query tidak butuh vocab."""
    return int.from_bytes(hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest(), "little")

# Konstanta pencampur n-gram (uint64 overflow, sama di build & query)
C1 = 0x9E3779B97F4A7C15
C2 = 0xC2B2AE3D27D4EB4F
C3 = 0x165667B19E3779F9
MASK = (1 << 64) - 1

def ngram_hashes_from_token_hashes(th):
    """th: list/array uint64 hash token -> numpy array uint64 hash 3-gram."""
    import numpy as np
    a = np.asarray(th, dtype=np.uint64)
    if a.size < 3:
        return np.empty(0, dtype=np.uint64)
    h = (a[:-2] * np.uint64(C1)) ^ (a[1:-1] * np.uint64(C2)) ^ (a[2:] * np.uint64(C3))
    h ^= h >> np.uint64(33)
    h *= np.uint64(0xFF51AFD7ED558CCD)
    h ^= h >> np.uint64(33)
    return h
