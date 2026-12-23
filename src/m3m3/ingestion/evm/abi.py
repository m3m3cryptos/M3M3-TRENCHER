"""Strict static ABI words. No coercion, truncation or noncanonical padding."""
from .wallet_v1 import _hex_data


def bytes32(word):
    return _hex_data(word, 32, "ABI word")


def uint(word, bits):
    if type(bits) is not int or not 8 <= bits <= 256 or bits % 8:
        raise ValueError("invalid ABI integer width")
    value = int(bytes32(word), 16)
    if value >= 1 << bits:
        raise ValueError("noncanonical unsigned padding")
    return value


def sint(word, bits):
    if type(bits) is not int or not 8 <= bits <= 256 or bits % 8:
        raise ValueError("invalid ABI integer width")
    value = int(bytes32(word), 16)
    if value >= 1 << 255:
        value -= 1 << 256
    if not -(1 << (bits - 1)) <= value < 1 << (bits - 1):
        raise ValueError("noncanonical signed extension")
    return value


def indexed_address(word):
    return "0x" + format(uint(word, 160), "040x")


def words(data, count):
    data = _hex_data(data, 32 * count, "ABI data")
    return tuple("0x" + data[2 + i * 64:2 + (i + 1) * 64] for i in range(count))
