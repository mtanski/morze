//go:build !bazel

package morze

/*
#cgo CFLAGS: -I../ffi/include
#cgo LDFLAGS: ${SRCDIR}/../../../target/release/libmorze_ffi.a -lisal -lpthread -ldl -lm
*/
import "C"
