// Command powprobe seals the argument words this oracle's Go leg actually reaches for
// math.Pow, so the Rust port is graded against the pinned toolchain's words rather than the
// host libm's. Go's math.Pow has no assembly implementation (math/stubs.go: haveArchPow is
// false on every architecture but s390x), so the pure-Go algorithm in math/pow.go is what
// produced vectors.jsonl; it calls Exp, which *is* hand-written assembly on arm64
// (math/exp_asm.go), and Log, which is pure Go on arm64 (math/log_asm.go covers amd64/s390x
// only). Those two ports already live in crates/rtc-media/src/send_side_bwe/traffic.rs, sealed
// and tested there against math_probe.txt and math_domain.txt, so this table only has to pin the
// arithmetic around them: Modf, Frexp, the integer squaring loop and the Ldexp tail.
//
// Rebuild with the pinned toolchain, exactly as captured in SOURCE.json math_probe:
//
//	GOTOOLCHAIN=local GOFLAGS=-mod=mod GOPROXY=off \\
//	  /opt/homebrew/bin/go run powprobe.go > powprobe.txt
//
// Each line is `kind exp_bits pow_input_bits result_bits` in lowercase hex, the first column
// naming which call site the row stands for:
//
//   - `alpha` - math.Pow(packetsPerFrameAlpha, exp) from expFilter.apply (protection.go:331),
//     over every distinct elapsed-millisecond value the sealed drive produces, a deterministic
//     grid across the integer and fractional sides of that range, and the exponent edges the
//     filter can reach after a long pause.
//   - `resoln` - math.Pow(float64(float32(width*height)/float32(704*576)), 0.3) from
//     protectionFactor (protection.go:172), over every resolution any sealed row reports plus
//     the degenerate and oversized ones the encoder can be handed.
//   - `special` - the branch structure of pow itself: the five early returns, the negative base
//     with integral and fractional exponents, zero and infinity on both sides, and the
//     yi >= 1<<63 large-exponent block.
package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
)

func main() {
	w := bufio.NewWriter(os.Stdout)
	defer w.Flush()
	row := func(kind string, x, y float64) {
		fmt.Fprintf(w, "%s %016x %016x %016x\n", kind,
			math.Float64bits(x), math.Float64bits(y), math.Float64bits(math.Pow(x, y)))
	}

	// Every elapsed-nanosecond delta the sealed drive produces, recovered from the marker steps of
	// the encode rows in vectors.jsonl: the filter advances only on a marked frame, and which
	// filter advances is the frame's latched key flag. Divided by 1e6 exactly as
	// expFilter.apply's caller does (encoder.go:472, :475). A delta that appears in the corpus but
	// not here is ungraded, so this list is regenerated with the corpus.
	const corpusNs = 1_000_000
	for _, ns := range []int64{
		1000000, 2000000, 3000000, 3500000, 4000000, 4900000, 5000000, 5600000,
		6000000, 7000000, 7300000, 9000000, 10000000, 10100000, 11000000, 11200000,
		12000000, 13000000, 17000000, 20000000, 21000000, 22000000, 23000000, 27300000,
		41000000, 48000000, 49000000, 97000000, 100000000, 132000000, 133000000, 165000000,
		166000000, 198000000, 205000000, 265000000, 297000000, 305000000, 342000000, 561000000,
		1687000000, 2046000000, 2410000000, 2607000000,
	} {
		row("alpha", 0.9999, float64(ns)/corpusNs)
	}
	// A deterministic grid over the same call site: tenth-millisecond resolution through the range
	// a stalled stream reaches in a second, whole milliseconds out to the largest sealed delta, and
	// a geometric tail. It is what makes the table a claim about the function rather than about the
	// 44 numbers above, and it is reproducible word for word.
	for i := int64(0); i <= 5000; i++ {
		row("alpha", 0.9999, float64(i)/10)
	}
	for i := int64(501); i <= 2700; i++ {
		row("alpha", 0.9999, float64(i))
	}
	for _, ms := range []float64{3000, 3333.3, 5000, 10000, 33333, 100000, 1e6, 1e9} {
		row("alpha", 0.9999, ms)
	}
	// The filter's alpha is a fixed constant, so the base only varies through 1 - alpha; sweep
	// both sides of 1 and the subnormal/overflow edges anyway, because the port must not depend
	// on the call site happening to stay inside one branch.
	for _, x := range []float64{
		0.9999, 0.9998999900004999, 0.9999000099995, 1, 1 - 0x1p-53, 1 + 0x1p-52, 0.5, 2, -0.5,
		0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.NaN(), 0x1p-1074, 0x1p1023,
	} {
		for _, y := range []float64{0, 1, 2, 3, 7, 100, 1000, 0.5, -0.5, -3, 0.3, 2607.3} {
			row("alpha-edge", x, y)
		}
	}

	// resolnFac: float64(float32 area ratio) raised to 0.3, then rounded to float32 by the
	// caller. Both the double and the float32 word are printed, because it is the float32 that
	// decides the table row index.
	for _, wh := range [][2]int{
		{704, 576}, {320, 180}, {1280, 720}, {1920, 1080}, {352, 288}, {640, 480}, {0, 0}, {-1, 576},
		{16, 16}, {1, 1}, {8191, 8191}, {4096, 4096}, {2560, 1440}, {160, 90}, {1080, 1920},
		{128, 72}, {1920, 1088}, {65535, 65535},
	} {
		wd, ht := wh[0], wh[1]
		if wd <= 0 || ht <= 0 {
			wd, ht = 704, 576
		}
		s := float32(wd*ht) / float32(704*576)
		x := float64(s)
		p := math.Pow(x, 0.3)
		fmt.Fprintf(w, "resoln %016x %016x %016x\n",
			math.Float64bits(x), math.Float64bits(0.3), math.Float64bits(p))
		fmt.Fprintf(w, "resoln32 %016x %016x %08x\n",
			math.Float64bits(x), math.Float64bits(0.3), math.Float32bits(1.0/float32(p)))
	}

	// pow's own branches, in source order (math/pow.go).
	row("special", 3, 0)
	row("special", 3, math.Copysign(0, -1))
	row("special", 1, 5)
	row("special", 1, math.Inf(1))
	row("special", 1, math.Inf(-1))
	row("special", 7, 1)
	row("special", math.NaN(), 2)
	row("special", 2, math.NaN())
	row("special", math.Copysign(0, -1), -3)
	row("special", math.Copysign(0, -1), -4)
	row("special", 0, -3.5)
	row("special", 0, math.Inf(-1))
	row("special", 0, math.Inf(1))
	row("special", 0, 3)
	row("special", 0, 4)
	row("special", 0, 3.5)
	row("special", -1, math.Inf(1))
	row("special", -1, math.Inf(-1))
	row("special", 2, math.Inf(1))
	row("special", 2, math.Inf(-1))
	row("special", 0.5, math.Inf(1))
	row("special", 0.5, math.Inf(-1))
	row("special", math.Inf(1), 3)
	row("special", math.Inf(1), -3)
	row("special", math.Inf(-1), 3)
	row("special", math.Inf(-1), -3)
	row("special", math.Inf(-1), 4)
	row("special", -8, 0.5)
	row("special", -8, -0.5)
	row("special", -8, 3)
	row("special", -8, 4)
	row("special", -8, 3.25)
	row("special", 2, 0.5)
	row("special", 2, -0.5)
	row("special", 2, 62)
	row("special", 2, 63)
	row("special", 2, 64)
	row("special", 2, 1e18)
	row("special", 2, 1e300)
	row("special", 0.5, 1e300)
	row("special", -2, 1e300)
	row("special", -0.5, 1e300)
	row("special", 1.0000000000000002, 1e16)
	row("special", 0.9999999999999998, 1e16)
	row("special", 1.1, 1e9)
	row("special", 0.9, -1e9)
	row("special", 0x1p-1074, 2)
	row("special", 0x1p1023, 2)
	row("special", 3, 1<<53)
	row("special", 3, 1<<62)

	// A deterministic sweep of the alpha call site, seeded so the rows are reproducible word for
	// word; it is what makes the table a claim about the function rather than about 100 numbers.
	// Kept small on purpose: the -sweep flag extends it for an out-of-tree check.
	if len(os.Args) > 1 && os.Args[1] == "-sweep" {
		st := uint64(0x2545f4914f6cdd1d)
		next := func() float64 {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			return float64(st%2607_400) / 400 // 0 .. 6518.5 ms in quarter-millisecond steps
		}
		for i := 0; i < 120_000; i++ {
			row("alpha", 0.9999, next())
		}
		for i := 0; i < 20_000; i++ {
			st ^= st << 13
			st ^= st >> 7
			st ^= st << 17
			x := float64(st%65_536) / float64(1+st%97)
			row("resoln", x, 0.3)
		}
	}
}
