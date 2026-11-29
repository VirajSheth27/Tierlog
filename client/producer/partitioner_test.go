package producer

import "testing"

// Test vectors from Kafka's UtilsTest.testMurmur2.
func TestMurmur2MatchesKafka(t *testing.T) {
	cases := map[string]int32{
		"21":                         -973932308,
		"foobar":                     -790332482,
		"a-little-bit-long-string":   -985981536,
		"a-little-bit-longer-string": -1486304829,
		"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
		"abc": 479470107,
	}
	for in, want := range cases {
		if got := Murmur2([]byte(in)); got != want {
			t.Errorf("Murmur2(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestDefaultPartitioner(t *testing.T) {
	p := &DefaultPartitioner{}
	a := p.Partition([]byte("user-42"), 7)
	for i := 0; i < 10; i++ {
		if p.Partition([]byte("user-42"), 7) != a {
			t.Fatal("same key must map to same partition")
		}
	}
	seen := map[int32]bool{}
	for i := 0; i < 6; i++ {
		seen[p.Partition(nil, 3)] = true
	}
	if len(seen) != 3 {
		t.Fatalf("round robin hit %d partitions", len(seen))
	}
	if got := p.Partition([]byte("x"), 1); got != 0 {
		t.Fatalf("single partition: %d", got)
	}
}
