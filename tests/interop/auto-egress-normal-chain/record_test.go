package main

import "testing"

// wantOpusConfigSamples is RFC 6716 §3.1 Table 2 written out per config as samples at 48 kHz. The
// table lives in record.go because the recorder has to time every packet it muxes without decoding
// it, and this file exists because the first version of that table was the CELT ladder repeated: it
// gave the twelve SILK-only configs 2.5/5/10/20 ms durations, where the RFC assigns them
// 10/20/40/60 ms, so a SILK frame's granulepos and the `Duration` derived from it came out four to
// six times short. Neither the oracle nor the candidate stream of this round's recorded legs
// exercised those rows — the filed `framing` histograms hold only TOC `78` (config 15) and `f8`
// (config 31) — which is exactly why a table that wrong stayed invisible until it was read back
// against the RFC.

var wantOpusConfigSamples = [32]int{
	480, 960, 1920, 2880, // SILK-only, narrowband: 10/20/40/60 ms
	480, 960, 1920, 2880, // SILK-only, medium-band
	480, 960, 1920, 2880, // SILK-only, wideband
	480, 960, 480, 960, // Hybrid: super-wideband 10/20 ms, then fullband 10/20 ms
	120, 240, 480, 960, // CELT-only, narrowband: 2.5/5/10/20 ms
	120, 240, 480, 960, // CELT-only, wideband
	120, 240, 480, 960, // CELT-only, super-wideband
	120, 240, 480, 960, // CELT-only, fullband
}

func TestOpusConfigSamplesAreRFC6716Table2(t *testing.T) {
	for config, want := range wantOpusConfigSamples {
		if got := opusConfigSamples[config]; got != want {
			t.Errorf("config %d: recorder times a frame as %d samples, RFC 6716 Table 2 says %d",
				config, got, want)
		}
	}
}

// TestOpusFrameEveryConfigIsAssignedAndTimed covers the two rules the recorder's drop decision rests
// on: every one of the 32 configs the five TOC bits can name is a real configuration (so a config
// byte is never on its own a reason to drop a packet — the first version refused config 31 as
// "reserved"), and the packet's sample total is the frame duration times the frame count the code
// bits signal.
func TestOpusFrameEveryConfigIsAssignedAndTimed(t *testing.T) {
	for config, samples := range wantOpusConfigSamples {
		for _, stereo := range []bool{false, true} {
			for _, tc := range []struct {
				code  int
				want  int
				extra []byte
			}{
				{0, samples, nil},
				{1, 2 * samples, []byte{0, 0}},
				{3, 3 * samples, []byte{3, 0}},
			} {
				toc := byte(config<<3) | byte(tc.code)
				if stereo {
					toc |= 0x04
				}
				p := append([]byte{toc}, tc.extra...)
				got, gotStereo, measured, err := opusFrame(p, 0)
				if err != nil {
					t.Errorf("config %d code %d stereo %v: refused: %v", config, tc.code, stereo, err)
					continue
				}
				if measured {
					t.Errorf("config %d code %d: timed from the clock rather than the TOC", config, tc.code)
				}
				if got != tc.want {
					t.Errorf("config %d code %d: %d samples, want %d", config, tc.code, got, tc.want)
				}
				if gotStereo != stereo {
					t.Errorf("config %d code %d: stereo bit read as %v, want %v", config, tc.code,
						gotStereo, stereo)
				}
			}
		}
	}
}

// TestOpusFrameCode2FallsBackToTheClock pins the one route that is not TOC-named: code 2 states its
// frame lengths as octets, which this recorder does not parse, so the duration comes from the RTP
// timestamp advance. `measured` is true for every code 2 packet either way, which is what makes the
// graded `timed_by_toc` column able to see that the clock was leaned on. A delta that cannot be a
// packet's worth of samples (zero, or past the 120 ms a packet can hold) falls back to the TOC's own
// frame duration.
func TestOpusFrameCode2FallsBackToTheClock(t *testing.T) {
	const config = 3 // SILK-only narrowband 60 ms, so the clock and the TOC disagree by 3x.
	cases := []struct {
		name  string
		delta int
		want  int
	}{
		{"timestamp advance", 960, 960},
		{"first packet has no delta", 0, wantOpusConfigSamples[config]},
		{"delta beyond one packet", 5761, wantOpusConfigSamples[config]},
	}
	for _, c := range cases {
		toc := byte(config<<3) | 0x04 | 2
		got, stereo, measured, err := opusFrame([]byte{toc, 1, 1, 1}, c.delta)
		if err != nil {
			t.Errorf("%s: refused: %v", c.name, err)
			continue
		}
		if !measured {
			t.Errorf("%s: a code 2 packet reports its duration as TOC-named", c.name)
		}
		if !stereo {
			t.Errorf("%s: stereo bit read as false", c.name)
		}
		if got != c.want {
			t.Errorf("%s: %d samples, want %d", c.name, got, c.want)
		}
	}
}

func TestStopAfterFailedJoin(t *testing.T) {
	rec := &recording{done: make(chan struct{}), errs: []string{"join: timeout"}}
	rec.abortJoin()
	select {
	case <-rec.done:
	default:
		t.Fatal("failed join did not release waiters")
	}
	for i := 0; i < 2; i++ {
		if len(rec.stop()) != 0 || len(rec.errs) != 1 || rec.errs[0] != "join: timeout" {
			t.Fatal("failed join must retain its error and produce no artifacts")
		}
	}
}
