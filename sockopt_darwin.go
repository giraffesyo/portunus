//go:build darwin

package portunus

// tcpNotSentLowat is TCP_NOTSENT_LOWAT from Darwin's <netinet/tcp.h>. It
// differs from Linux's value (0x201 rather than 25), so sharing one constant
// across platforms would silently set an unrelated socket option on one of
// them. It is spelled out rather than taken from syscall, whose Darwin tables
// define it only on arm64, which left the package unbuildable on Intel Macs.
const tcpNotSentLowat = 0x201
