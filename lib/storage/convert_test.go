package storage

import (
	"bytes"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
)

// TestConvertSingleNodeIndexItem verifies that ConvertSingleNodeIndexItem turns
// a single-node index item into exactly the bytes the cluster marshalers
// produce for tenant 0:0, for every nsPrefix.
//
// The cluster items are built with the real production helpers
// (marshalCommonPrefix, MetricName.Marshal, TSID.Marshal). The single-node
// items are the same bytes with the tenant (8 zero bytes) removed from the
// common prefix, the embedded MetricName and the embedded TSID.
func TestConvertSingleNodeIndexItem(t *testing.T) {
	mn := &MetricName{
		MetricGroup: []byte("http_requests_total"),
		Tags: []Tag{
			{Key: []byte("instance"), Value: []byte("host-1:9090")},
			{Key: []byte("job"), Value: []byte("node")},
		},
	}
	mnCluster := mn.Marshal(nil)                    // 8 zero bytes + body
	mnSingle := mn.MarshalNoAccountIDProjectID(nil) // body only
	if !bytes.Equal(mnCluster, append(make([]byte, 8), mnSingle...)) {
		t.Fatalf("unexpected MetricName encodings:\ncluster=%X\nsingle =%X", mnCluster, mnSingle)
	}

	tsid := &TSID{
		MetricGroupID: 0x1122334455667788,
		JobID:         0x99aabbcc,
		InstanceID:    0xddeeff00,
		MetricID:      0x0102030405060708,
	}
	tsidCluster := tsid.Marshal(nil) // 8 zero bytes + body
	tsidSingle := tsidCluster[8:]    // body only
	if len(tsidCluster) != marshaledTSIDSize || len(tsidSingle) != singleNodeTSIDSize {
		t.Fatalf("unexpected TSID sizes: cluster=%d single=%d", len(tsidCluster), len(tsidSingle))
	}

	const metricID = uint64(0x0102030405060708)
	const date = uint64(20000)
	tagPayload := (&Tag{Key: []byte("job"), Value: []byte("node")}).Marshal(nil)
	metricIDBytes := encoding.MarshalUint64(nil, metricID)
	dateBytes := encoding.MarshalUint64(nil, date)

	concat := func(chunks ...[]byte) []byte {
		var out []byte
		for _, c := range chunks {
			out = append(out, c...)
		}
		return out
	}

	tests := []struct {
		name    string
		cluster []byte
		single  []byte
	}{
		{
			name:    "MetricNameToTSID",
			cluster: concat([]byte{nsPrefixMetricNameToTSID}, mnCluster, []byte{kvSeparatorChar}, tsidCluster),
			single:  concat([]byte{nsPrefixMetricNameToTSID}, mnSingle, []byte{kvSeparatorChar}, tsidSingle),
		},
		{
			name:    "TagToMetricIDs",
			cluster: concat(marshalCommonPrefix(nil, nsPrefixTagToMetricIDs, 0, 0), tagPayload, metricIDBytes),
			single:  concat([]byte{nsPrefixTagToMetricIDs}, tagPayload, metricIDBytes),
		},
		{
			name:    "MetricIDToTSID",
			cluster: concat(marshalCommonPrefix(nil, nsPrefixMetricIDToTSID, 0, 0), metricIDBytes, tsidCluster),
			single:  concat([]byte{nsPrefixMetricIDToTSID}, metricIDBytes, tsidSingle),
		},
		{
			name:    "MetricIDToMetricName",
			cluster: concat(marshalCommonPrefix(nil, nsPrefixMetricIDToMetricName, 0, 0), metricIDBytes, mnCluster),
			single:  concat([]byte{nsPrefixMetricIDToMetricName}, metricIDBytes, mnSingle),
		},
		{
			name:    "DeletedMetricID",
			cluster: concat([]byte{nsPrefixDeletedMetricID}, metricIDBytes),
			single:  concat([]byte{nsPrefixDeletedMetricID}, metricIDBytes),
		},
		{
			name:    "DateToMetricID",
			cluster: concat(marshalCommonPrefix(nil, nsPrefixDateToMetricID, 0, 0), dateBytes, metricIDBytes),
			single:  concat([]byte{nsPrefixDateToMetricID}, dateBytes, metricIDBytes),
		},
		{
			name:    "DateTagToMetricIDs",
			cluster: concat(marshalCommonPrefix(nil, nsPrefixDateTagToMetricIDs, 0, 0), dateBytes, tagPayload, metricIDBytes),
			single:  concat([]byte{nsPrefixDateTagToMetricIDs}, dateBytes, tagPayload, metricIDBytes),
		},
		{
			name:    "DateMetricNameToTSID",
			cluster: concat([]byte{nsPrefixDateMetricNameToTSID}, dateBytes, mnCluster, []byte{kvSeparatorChar}, tsidCluster),
			single:  concat([]byte{nsPrefixDateMetricNameToTSID}, dateBytes, mnSingle, []byte{kvSeparatorChar}, tsidSingle),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ConvertSingleNodeIndexItem(nil, tc.single)
			if !bytes.Equal(got, tc.cluster) {
				t.Fatalf("transform mismatch for %s:\n got=%X\nwant=%X", tc.name, got, tc.cluster)
			}
			// Appending to a non-empty dst must preserve the prefix.
			prefix := []byte("PREFIX")
			got2 := ConvertSingleNodeIndexItem(append([]byte{}, prefix...), tc.single)
			if !bytes.Equal(got2, append(prefix, tc.cluster...)) {
				t.Fatalf("transform does not append correctly for %s", tc.name)
			}
		})
	}
}
