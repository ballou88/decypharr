package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// linkProvider caches its link until DeleteLink, like the account cache does.
type linkProvider struct {
	debrid.Client
	url     string
	cached  bool
	fetches int
}

func (p *linkProvider) GetDownloadLink(_ context.Context, _ string, f *types.File) (types.DownloadLink, error) {
	if !p.cached {
		p.fetches++
		p.cached = true
	}
	return types.DownloadLink{Debrid: "torbox", Filename: f.Name, Link: f.Link, DownloadLink: p.url}, nil
}

func (p *linkProvider) DeleteLink(types.DownloadLink) error {
	p.cached = false
	return nil
}

func TestResolveLinkRetriesNotFound(t *testing.T) {
	old := notFoundDelays
	notFoundDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { notFoundDelays = old })

	for name, tc := range map[string]struct {
		failures, wantHeads int32
		status              int
		wantErr             bool
	}{
		"404 that clears":         {failures: 5, wantHeads: 6, status: http.StatusNotFound},
		"404 that stays":          {failures: 99, wantHeads: 6, status: http.StatusNotFound, wantErr: true},
		"other permanent failure": {failures: 99, wantHeads: 1, status: http.StatusUnauthorized, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			var heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if heads.Add(1) <= tc.failures {
					w.WriteHeader(tc.status)
				}
			}))
			defer server.Close()

			provider := &linkProvider{url: server.URL}
			clients := xsync.NewMap[string, debrid.Client]()
			clients.Store("torbox", provider)
			d := &Downloader{logger: zerolog.Nop(), manager: &Manager{
				linkService: link.New(clients, nil, nil, nil, server.Client(), 0, zerolog.Nop()),
			}}
			entry := &storage.Entry{
				InfoHash: "abc", ActiveProvider: "torbox",
				Files: map[string]*storage.File{"book.epub": {Name: "book.epub"}},
				Providers: map[string]*storage.ProviderEntry{"torbox": {
					ID: "1", Files: map[string]*storage.ProviderFile{"book.epub": {Id: "1", Link: "torbox://1/1"}},
				}},
			}

			_, err := d.resolveLinkWithRetry(t.Context(), entry, "book.epub")
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if heads.Load() != tc.wantHeads || provider.fetches != int(tc.wantHeads) {
				t.Fatalf("checks = %d, link fetches = %d, want %d of each", heads.Load(), provider.fetches, tc.wantHeads)
			}
		})
	}
}
