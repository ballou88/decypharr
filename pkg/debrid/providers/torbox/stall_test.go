package torbox

import (
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func TestStalledTorrentFailsOnlyAfterGrace(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	tb := testTorbox("")
	stalled := &torboxInfo{Id: 7, DownloadState: "stalled (no seeds)"}
	check := func(step string, data *torboxInfo, want types.TorrentStatus) {
		t.Helper()
		if got := tb.torrentStatus(data); got != want {
			t.Fatalf("%s: status = %q, want %q", step, got, want)
		}
	}
	age := func(d time.Duration) { tb.stalledSince.Store(7, time.Now().Add(-d)) }

	check("first stall", stalled, types.TorrentStatusDownloading)
	age(stallGrace - time.Minute)
	check("inside grace", stalled, types.TorrentStatusDownloading)
	age(stallGrace + time.Minute)
	check("past grace", stalled, types.TorrentStatusError)

	// Any other state ends the stall, so the next one gets a full grace period.
	check("recovered", &torboxInfo{Id: 7, DownloadState: "downloading"}, types.TorrentStatusDownloading)
	check("stalled again", stalled, types.TorrentStatusDownloading)

	// Other failures are not delayed.
	check("failed", &torboxInfo{Id: 8, DownloadState: "failed"}, types.TorrentStatusError)
}
