package mux

import "testing"

func TestPingStatisticsKeepLossSeparateFromRTT(t *testing.T) {
	result := summarizePing("2", 4, []float64{90, 30, 60})
	if result.Sent != 4 || result.Replies != 3 || result.NoReplyPct != 25 || *result.MinimumMS != 30 || *result.MedianMS != 60 || *result.MaximumMS != 90 || *result.JitterMS != 45 {
		t.Fatalf("unexpected summary: %+v", result)
	}
	missed := summarizePing("2", 4, nil)
	if missed.NoReplyPct != 100 || missed.MedianMS != nil || missed.JitterMS != nil {
		t.Fatalf("unexpected offline summary: %+v", missed)
	}
}
