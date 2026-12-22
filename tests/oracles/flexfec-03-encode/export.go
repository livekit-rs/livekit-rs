// Export shims for the sealed v1.14.1 sender-side FlexFEC package.
//
// This file is the only non-upstream code inside the staged package. Every function is a direct
// call to, or a field read of, an identifier in encoder.go / protection.go / loss_aggregator.go /
// decoder.go, with no branch, no arithmetic and no reordering, so the vectors are the sealed code's
// behaviour and not a reimplementation. It exists because Go marks the protection logic, the rate
// table and the encoder's in-progress group state private, and the producer must observe them.
package flexfec

import (
	"math"

	pionflexfec "github.com/pion/interceptor/pkg/flexfec"
	"github.com/pion/rtp"
)

// ParamsView mirrors the private adaptiveParams field for field.
type ParamsView struct {
	Loss               uint8
	RttMs              int64
	BitrateKbps        float64
	FrameRate          float64
	PacketsPerFrame    float64
	PacketsPerFrameKey float64
	Width              int
	Height             int
}

func params(v ParamsView) adaptiveParams {
	return adaptiveParams{
		loss:               v.Loss,
		rttMs:              v.RttMs,
		bitrateKbps:        v.BitrateKbps,
		frameRate:          v.FrameRate,
		packetsPerFrame:    v.PacketsPerFrame,
		packetsPerFrameKey: v.PacketsPerFrameKey,
		width:              v.Width,
		height:             v.Height,
	}
}

func SelProtectionFactorFromPercent(percent uint32) uint8 {
	return ProtectionFactorFromPercent(percent)
}

func SelProtectionFactorToPercent(factor uint8) uint32 {
	return protectionFactorToPercent(factor)
}

func SelConvertFECRate(codeRate uint8) uint8 {
	return convertFECRate(codeRate)
}

func SelBoostCodeRateKey(packetFrameDelta uint8, packetFrameKey uint8) int {
	return boostCodeRateKey(packetFrameDelta, packetFrameKey)
}

func SelBitsPerFrame(v ParamsView) int {
	p := params(v)
	return p.bitsPerFrame()
}

func SelBitRateTooLowForFec(v ParamsView) bool {
	p := params(v)
	return bitRateTooLowForFec(&p)
}

// SelProtectionFactorRaw returns the table-domain factors (relative to source plus repair
// packets) before adaptiveProtectionFactors applies the low-RTT, low-bitrate and ConvertFECRate steps.
func SelProtectionFactorRaw(v ParamsView) (uint8, uint8) {
	p := params(v)
	return protectionFactor(&p)
}

func SelAdaptiveProtectionFactors(v ParamsView) (uint8, uint8) {
	return adaptiveProtectionFactors(params(v))
}

func SelFecRateTable() []uint8 {
	return fecRateTable[:]
}

// SelMaxEncoderMediaPacketSize exposes the private media-size reserve so the producer can build a
// group at the exact limit instead of hard-coding 1452.
func SelMaxEncoderMediaPacketSize() int {
	return maxEncoderMediaPacketSize
}

func SelConstants() map[string]int64 {
	return map[string]int64{
		"MaxProtectionPercent":       int64(MaxProtectionPercent),
		"MaxMediaPacketsPerGroup":    MaxMediaPacketsPerGroup,
		"maxEncoderGroupAgeNs":       int64(maxEncoderGroupAge),
		"overheadUpdateIntervalNs":   int64(overheadUpdateInterval),
		"maxEncoderMediaPacketSize":  maxEncoderMediaPacketSize,
		"InvalidLayer":               InvalidLayer,
		"minRateWindowNs":            int64(minRateWindow),
		"packetLossMax":              packetLossMax,
		"fecRateTableSize":           fecRateTableSize,
		"adaptiveNumLayers":          adaptiveNumLayers,
		"adaptiveMaxPayloadSize":     adaptiveMaxPayloadSize,
		"adaptiveDefaultWidth":       adaptiveDefaultWidth,
		"adaptiveDefaultHeight":      adaptiveDefaultHeight,
		"lowRttNackMs":               lowRttNackMs,
		"maxRttTurnOffFecMs":         maxRttTurnOffFecMs,
		"maxBytesPerFrameForFec":     maxBytesPerFrameForFec,
		"maxBytesPerFrameForFecLow":  maxBytesPerFrameForFecLow,
		"maxBytesPerFrameForFecHigh": maxBytesPerFrameForFecHigh,
		"lossPrHistorySize":          lossPrHistorySize,
		"lossPrShortFilterWinMs":     lossPrShortFilterWinMs,
		"minLossSamplePackets":       minLossSamplePackets,
		"maxLossSampleSequenceJump":  maxLossSampleSequenceJump,
		"maxMediaPacketSize":         maxMediaPacketSize,
		"maxProtectedPackets":        maxProtectedPackets,
		"fecMask0Bits":               fecMask0Bits,
		"fecMask1Bits":               fecMask1Bits,
		"fecMask2Bits":               fecMask2Bits,
		"pionBaseFec03HeaderSize":    pionflexfec.BaseFec03HeaderSize,
		"pionMaxMediaPackets":        int64(pionflexfec.MaxMediaPackets),
		"pionMaxFecPackets":          int64(pionflexfec.MaxFecPackets),
	}
}

// SelFloatConstants returns the float64 constants as exact IEEE-754 bits, because a decimal
// rendering would make the corpus depend on formatting.
func SelFloatConstants() map[string]uint64 {
	return map[string]uint64{
		"packetsPerFrameAlpha":    math.Float64bits(packetsPerFrameAlpha),
		"expFilterValueUndefined": math.Float64bits(expFilterValueUndefined),
	}
}

// SelLossFilter exposes the private max-window filter step by step. newLossFilter is the sealed
// constructor, which pre-sets every history slot to "unused".
func SelNewLossFilter() *lossFilter { return ptr(newLossFilter()) }

func ptr(v lossFilter) *lossFilter { return &v }

func SelFilteredLoss(f *lossFilter, nowMs int64, lossPr255 uint8) uint8 {
	return f.filteredLoss(nowMs, lossPr255)
}

type LossFilterState struct {
	ShortMax uint8   `json:"short_max"`
	Times    []int64 `json:"times"`
	Losses   []uint8 `json:"losses"`
}

func SelLossFilterState(f *lossFilter) LossFilterState {
	st := LossFilterState{ShortMax: f.shortMax, Times: make([]int64, lossPrHistorySize), Losses: make([]uint8, lossPrHistorySize)}
	for i, s := range f.history {
		st.Times[i] = s.timeMs
		st.Losses[i] = s.lossPr255
	}
	return st
}

// SelExpFilter exposes the private ExpFilter, whose filtered value is only readable in-package.
// It goes through the sealed constructor so the undefined starting value is Go's own.
func SelNewExpFilter(alpha float64) *expFilter {
	return ptrExp(newExpFilter(alpha))
}

func ptrExp(v expFilter) *expFilter { return &v }

func SelExpApply(f *expFilter, exp float64, sample float64) float64 {
	f.apply(exp, sample)
	return f.filtered
}

func SelExpFilterState(f *expFilter) (float64, float64) { return f.alpha, f.filtered }

// SelEncoderGroupCount is the private in-progress protection block length.
func SelEncoderGroupCount(e *Encoder) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.count
}

func SelEncoderStorageAllocated(e *Encoder) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.media != nil
}

func SelEncoderProtection(e *Encoder) (int, uint8) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return int(e.protection.Mode), e.protection.Factor
}

func SelEncoderAdaptiveFactors(e *Encoder) (uint8, uint8) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.adaptive.deltaFactor, e.adaptive.keyFactor
}

func SelEncoderFrame(e *Encoder) (uint32, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.frameTimestamp, e.frameKey
}

func SelEncoderMeasurement(e *Encoder) (uint64, uint64, int64, uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sentMediaBytes, e.sentRepairBytes, e.overheadUpdatedAt, e.measuredPercent
}

func SelEncoderAdaptiveRates(e *Encoder) (float64, float64, float64, float64, int, uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.adaptive.bitrateKbps, e.adaptive.frameRate, e.adaptive.packetsPerFrame.filtered,
		e.adaptive.packetsPerFrameKey.filtered, e.adaptive.frameBytes, e.adaptive.windowBytes
}

func SelEncoderSequenceNumber(e *Encoder) uint16 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sequenceNumber
}

// CoverageRow is one fec slot of pion's interleaved protection map.
type CoverageRow struct {
	Index   uint32 `json:"index"`
	Covered []int  `json:"covered"`
	Mask1   uint16 `json:"mask1"`
	Mask2   uint32 `json:"mask2"`
	Mask3   uint64 `json:"mask3"`
}

// SelCoverage builds pion's coverage map for numMedia packets protected by numFec repairs and
// returns each slot's covered media indices plus the three extracted wire masks. The packets are
// placeholders carrying their own index, because the map depends only on the two counts.
func SelCoverage(numMedia int, numFec uint32) []CoverageRow {
	packets := make([]rtp.Packet, numMedia)
	for i := range packets {
		packets[i] = rtp.Packet{Payload: []byte{byte(i)}}
	}
	coverage := pionflexfec.NewCoverage(packets, numFec)
	rows := make([]CoverageRow, 0, numFec)
	for index := uint32(0); index < numFec; index++ {
		iter := coverage.GetCoveredBy(index)
		covered := []int{}
		for iter.HasNext() {
			covered = append(covered, int(iter.Next().Payload[0]))
		}
		rows = append(rows, CoverageRow{
			Index:   index,
			Covered: covered,
			Mask1:   coverage.ExtractMask1(index),
			Mask2:   coverage.ExtractMask2(index),
			Mask3:   coverage.ExtractMask3_03(index),
		})
	}
	return rows
}

// SelZeroExtensions returns a copy of raw with the given RFC 8285 extension values cleared, which is
// exactly what the sealed decoder does to every packet it reads out of the store before XOR-ing. The
// producer needs it to state the recovery expectation in the same terms the receiver uses.
func SelZeroExtensions(raw []byte, ids []uint8) []byte {
	out := append([]byte(nil), raw...)
	zeroExtensions(out, ids)
	return out
}
