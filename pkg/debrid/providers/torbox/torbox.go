package torbox

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	json "github.com/bytedance/sonic"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/version"
	"go.uber.org/ratelimit"
)

var planSlots = map[string]int{
	"essential": 3,
	"standard":  5,
	"pro":       10,
}

type Torbox struct {
	Host                  string `json:"host"`
	APIKey                string
	accountsManager       *account.Manager
	autoExpiresLinksAfter time.Duration
	client                *request.Client
	submitClient          *request.Client
	logger                zerolog.Logger
	Profile               *types.Profile
	config                config.Debrid
	downloadPresentCache  sync.Map
	downloadPresentMu     sync.Mutex
	downloadPresentLoaded bool

	// stalledSince maps a torrent id to when it was first seen stalled.
	stalledSince sync.Map
}

// stallGrace is how long a torrent may stay "stalled (no seeds)" before it
// counts as failed. TorBox reports it seconds after an add, while it is still
// finding peers, and such torrents can go on to complete. The limit still
// matters: remove_stalled_after skips downloading torrents, so a dead one
// would otherwise wait forever.
const stallGrace = 30 * time.Minute

func New(dc config.Debrid, ratelimits map[string]ratelimit.Limiter) (*Torbox, error) {
	cfg := config.Get()
	headers := map[string]string{
		"Authorization": fmt.Sprintf("Bearer %s", dc.APIKey),
	}
	if dc.UserAgent != "" {
		headers["User-Agent"] = dc.UserAgent
	} else {
		headers["User-Agent"] = fmt.Sprintf("Decypharr/%s (%s; %s)", version.GetInfo(), runtime.GOOS, runtime.GOARCH)
	}
	_log := logger.New(dc.Name)

	// TorBox enforces a hard cap of 300 req/min per API key, applied
	// synchronously across all servers since v8.4 (Feb 2026, GAP-002).
	// Default to that limit if the user has not configured one explicitly.
	mainRL := ratelimits["main"]
	if mainRL == nil {
		mainRL = ratelimit.New(300, ratelimit.Per(time.Minute), ratelimit.WithSlack(30))
	}
	// The cap counts per key, not per workload, so list traffic and submit
	// traffic authenticated with the same key have to share one bucket. Giving
	// each its own would let a refresh sweep and an import burst together emit
	// twice the configured limit against a single key and earn the 429s the
	// limiter exists to prevent.
	submitRL := mainRL
	if !onlyUsesKey(dc.DownloadAPIKeys, dc.APIKey) {
		submitRL = ratelimits["download"]
		if submitRL == nil {
			submitRL = ratelimit.New(300, ratelimit.Per(time.Minute), ratelimit.WithSlack(30))
		}
	}

	newClient := func(rateLimiter ratelimit.Limiter) *request.Client {
		opts := []request.ClientOption{
			request.WithHeaders(headers),
			request.WithRateLimiter(rateLimiter),
			request.WithMaxRetries(cfg.Retries),
			request.WithRetryableStatus(http.StatusTooManyRequests, http.StatusBadGateway),
			request.WithLogger(_log),
		}
		if dc.Proxy != "" {
			opts = append(opts, request.WithProxy(dc.Proxy))
		}
		return request.New(opts...)
	}

	autoExpiresLinksAfter, err := utils.ParseDuration(dc.AutoExpireLinksAfter)
	if autoExpiresLinksAfter == 0 || err != nil {
		autoExpiresLinksAfter = 48 * time.Hour
	}

	tb := &Torbox{
		Host:                  "https://api.torbox.app/v1",
		APIKey:                dc.APIKey,
		accountsManager:       account.NewManager(dc, submitRL, _log),
		config:                dc,
		autoExpiresLinksAfter: autoExpiresLinksAfter,
		client:                newClient(mainRL),
		submitClient:          newClient(submitRL),
		logger:                _log,
	}
	return tb, nil
}

// onlyUsesKey reports whether the download keys are just the main key, in which
// case download traffic spends the same per-key budget as everything else.
func onlyUsesKey(downloadKeys []string, apiKey string) bool {
	for _, key := range downloadKeys {
		if key != "" && key != apiKey {
			return false
		}
	}
	return true
}

func (tb *Torbox) Config() config.Debrid {
	return tb.config
}

func (tb *Torbox) Logger() zerolog.Logger {
	return tb.logger
}

func (tb *Torbox) submissionClient() *request.Client {
	if tb.submitClient != nil {
		return tb.submitClient
	}
	return tb.client
}

// doGet performs a GET request and unmarshals the response
func (tb *Torbox) doGet(endpoint string, queryParams map[string]string, result any) (*http.Response, error) {
	return tb.doGetWithClient(context.Background(), tb.client, endpoint, queryParams, result)
}

func (tb *Torbox) doGetWithClient(ctx context.Context, client *request.Client, endpoint string, queryParams map[string]string, result any) (*http.Response, error) {
	u, err := url.Parse(tb.Host + endpoint)
	if err != nil {
		return nil, err
	}

	if queryParams != nil {
		q := u.Query()
		for k, v := range queryParams {
			q.Set(k, v)
		}
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	return client.DoJSON(req, result)
}

func (tb *Torbox) doPostFormWithClient(client *request.Client, endpoint string, formData map[string]string, result any) (*http.Response, error) {
	form := url.Values{}
	for k, v := range formData {
		form.Set(k, v)
	}

	req, err := http.NewRequest(http.MethodPost, tb.Host+endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	return client.DoJSON(req, result)
}

// doPostJSON performs a POST request with a JSON body.
func (tb *Torbox) doPostJSON(endpoint string, payload any, result any) (*http.Response, error) {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequest(http.MethodPost, tb.Host+endpoint, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	return tb.client.DoJSON(req, result)
}

func (tb *Torbox) IsAvailable(hashes []string) (map[string]bool, error) {
	result := make(map[string]bool)

	for i := 0; i < len(hashes); i += 100 {
		end := min(i+100, len(hashes))

		validHashes := make([]string, 0, end-i)
		for _, hash := range hashes[i:end] {
			if hash != "" {
				validHashes = append(validHashes, hash)
			}
		}

		if len(validHashes) == 0 {
			continue
		}

		hashStr := strings.Join(validHashes, ",")
		var res AvailableResponse

		resp, err := tb.doGet("/api/torrents/checkcached", map[string]string{"hash": hashStr}, &res)
		if err != nil {
			return result, fmt.Errorf("check availability: %w", err)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return result, fmt.Errorf("check availability: HTTP %d", resp.StatusCode)
		}
		if !res.Success {
			return result, fmt.Errorf("check availability: %v", res.Error)
		}
		cached := make(map[string]bool)
		if res.Data != nil {
			for h, item := range *res.Data {
				cached[strings.ToLower(h)] = item.Size > 0
			}
		}
		for _, h := range validHashes {
			result[h] = cached[strings.ToLower(h)]
		}
	}
	return result, nil
}

func (tb *Torbox) SubmitMagnet(torrent *types.Torrent) (*types.Torrent, error) {
	var data AddMagnetResponse

	formData := map[string]string{
		"magnet": torrent.Magnet.Link,
	}
	if !torrent.DownloadUncached {
		formData["add_only_if_cached"] = "true"
	}

	resp, err := tb.doPostFormWithClient(tb.submissionClient(), "/api/torrents/createtorrent", formData, &data)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	// An array response can list several torrents; take the one for this hash.
	var id, queuedId int
	for _, added := range data.Data {
		if len(data.Data) == 1 || strings.EqualFold(added.Hash, torrent.InfoHash) {
			id = cmp.Or(added.TorrentId, added.Id)
			queuedId = added.QueuedId
			break
		}
	}
	switch {
	case id != 0:
		torrent.Id = strconv.Itoa(id)
	case queuedId != 0:
		// At the active download limit TorBox queues the add and starts it when a
		// slot frees up. Track it by its queued id until it gets a torrent id.
		tb.logger.Info().Str("hash", torrent.InfoHash).Int("queued_id", queuedId).Msg("TorBox queued the torrent (active download limit)")
		torrent.Id = queuedPrefix + strconv.Itoa(queuedId)
	default:
		return nil, fmt.Errorf("error adding torrent")
	}
	torrent.Debrid = tb.config.Name
	torrent.Added = time.Now()

	return torrent, nil
}

func (tb *Torbox) getTorboxStatus(status string, finished bool) types.TorrentStatus {
	if finished {
		return types.TorrentStatusDownloaded
	}
	status = regexp.MustCompile(`\s*\(.*?\)\s*`).ReplaceAllString(status, "")

	switch status {
	// TorBox reports an uncached add as "checking" for its first seconds and
	// "processing" between download and "completed". Both are healthy; left
	// out, they fail a working download a few seconds after it is added.
	case "paused", "downloading", "checking", "processing", "checkingResumeData", "metaDL", "pausedUP",
		"queuedUP", "checkingUP", "forcedUP", "allocating", "pausedDL",
		"queuedDL", "checkingDL", "forcedDL", "moving", "incomplete", "queued":
		return types.TorrentStatusDownloading
	case "completed", "cached", "uploading", "downloaded":
		return types.TorrentStatusDownloaded
	default:
		return types.TorrentStatusError
	}
}

func isStalled(state string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(state)), "stalled")
}

// stalledFor reports how long a torrent has been stalled without a break,
// starting the clock on the first call.
func (tb *Torbox) stalledFor(id int) time.Duration {
	since, seen := tb.stalledSince.LoadOrStore(id, time.Now())
	if !seen {
		tb.logger.Info().Int("id", id).Dur("grace", stallGrace).Msg("TorBox torrent stalled, waiting for seeds")
	}
	return time.Since(since.(time.Time))
}

// torrentStatus is the torrent status for a TorBox torrent. TorBox reports an
// uncached torrent "uploading" or "completed" while it is still moving the
// files into its own storage, before download_finished is set - and files
// only get a link once it is. It stays downloading until download_finished is
// set and the torrent has files, so completion never runs against an empty
// file list ("Downloading 0 files..." / "no valid download links available").
func (tb *Torbox) torrentStatus(data *torboxInfo) types.TorrentStatus {
	status := tb.getTorboxStatus(data.DownloadState, data.DownloadFinished)
	if !data.DownloadFinished && isStalled(data.DownloadState) {
		if tb.stalledFor(data.Id) < stallGrace {
			return types.TorrentStatusDownloading
		}
	} else {
		tb.stalledSince.Delete(data.Id)
	}
	if status == types.TorrentStatusError {
		// Name the raw TorBox state: the caller's "has error" alone does not say
		// which state was unmapped.
		tb.logger.Warn().Str("download_state", data.DownloadState).Int("id", data.Id).
			Str("name", data.Name).Msg("TorBox state mapped to error")
	}
	if status == types.TorrentStatusDownloaded && (!data.DownloadFinished || len(data.Files) == 0) {
		return types.TorrentStatusDownloading
	}
	return status
}

func (tb *Torbox) GetTorrent(torrentId string) (*types.Torrent, error) {
	if strings.HasPrefix(torrentId, queuedPrefix) {
		t := &types.Torrent{Id: torrentId, Debrid: tb.config.Name, Files: make(map[string]types.File)}
		return t, tb.updateQueued(tb.client, t)
	}
	var res InfoResponse

	resp, err := tb.doGet("/api/torrents/mylist", map[string]string{"id": torrentId}, &res)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	data := res.Data
	if data == nil {
		return nil, fmt.Errorf("error getting torrent")
	}
	t := &types.Torrent{
		Id:               strconv.Itoa(data.Id),
		InfoHash:         data.Hash,
		Name:             data.Name,
		Bytes:            data.Size,
		Progress:         data.Progress * 100,
		Status:           tb.torrentStatus(data),
		Speed:            data.DownloadSpeed,
		Seeders:          data.Seeds,
		Filename:         data.Name,
		OriginalFilename: data.Name,
		Debrid:           tb.config.Name,
		Files:            make(map[string]types.File),
		Added:            data.CreatedAt,
	}
	cfg := config.Get()

	for _, f := range data.Files {
		fileName := filepath.Base(f.Name)
		if err := cfg.ValidateFileAllowed(f.AbsolutePath, f.Size); err != nil {
			continue
		}

		file := types.File{
			TorrentId: t.Id,
			Id:        strconv.Itoa(f.Id),
			Name:      fileName,
			Size:      f.Size,
			Path:      f.Name,
		}

		if data.DownloadFinished {
			file.Link = fmt.Sprintf("torbox://%s/%d", t.Id, f.Id)
		}

		t.Files[fileName] = file
	}
	var cleanPath string
	if len(t.Files) > 0 {
		cleanPath = path.Clean(data.Files[0].Name)
	} else {
		cleanPath = path.Clean(data.Name)
	}

	t.OriginalFilename = strings.Split(cleanPath, "/")[0]
	t.Debrid = tb.config.Name

	return t, nil
}

func (tb *Torbox) loadDownloadPresent(ctx context.Context) error {
	offset := 0
	total := 0
	for {
		var res TorrentsListResponse
		resp, err := tb.doGetWithClient(ctx, tb.client, "/api/torrents/mylist", map[string]string{"offset": fmt.Sprintf("%d", offset)}, &res)
		if err != nil {
			return err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
		}
		if res.Data == nil || len(*res.Data) == 0 {
			break
		}
		for _, t := range *res.Data {
			tb.downloadPresentCache.Store(strconv.Itoa(t.Id), t.DownloadPresent)
		}
		total += len(*res.Data)
		offset += len(*res.Data)
	}
	tb.logger.Info().Int("count", total).Msg("loaded download_present cache for repair")
	return nil
}

func (tb *Torbox) UpdateTorrent(t *types.Torrent) error {
	return tb.updateTorrentWithClient(tb.client, t)
}

func (tb *Torbox) updateTorrentWithClient(client *request.Client, t *types.Torrent) error {
	if strings.HasPrefix(t.Id, queuedPrefix) {
		return tb.updateQueued(client, t)
	}
	var res InfoResponse

	resp, err := tb.doGetWithClient(context.Background(), client, "/api/torrents/mylist", map[string]string{"id": t.Id, "bypass_cache": "true"}, &res)
	if err != nil {
		return err
	}

	// TorBox answers ITEM_NOT_FOUND as a 404, sometimes with an empty data object.
	notFound := resp.StatusCode == http.StatusNotFound ||
		(resp.StatusCode >= 200 && resp.StatusCode < 300 && (res.Data == nil || res.Data.Id == 0))
	if notFound && !t.Added.IsZero() && time.Since(t.Added) < visibilityGrace {
		// For the first seconds after createtorrent returns an id, TorBox's
		// per-id lookup and its list both flap between found and not found.
		// Ask again by id rather than scanning the whole account.
		return errNotVisibleYet
	}
	if notFound && t.InfoHash != "" {
		// TorBox can move a just-created torrent into its queue (active download
		// limit), so its id stops resolving. Find it again by hash before calling
		// it failed.
		return tb.updateQueued(client, t)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	if notFound {
		return fmt.Errorf("torbox: torrent %s not found", t.Id)
	}
	data := res.Data
	name := data.Name

	t.Name = name
	t.Bytes = data.Size
	t.Progress = data.Progress * 100
	t.Status = tb.torrentStatus(data)
	t.Speed = data.DownloadSpeed
	t.Seeders = data.Seeds
	t.Filename = name
	t.OriginalFilename = name
	if data.Hash != "" {
		t.InfoHash = data.Hash
	}
	t.Debrid = tb.config.Name

	t.Files = make(map[string]types.File)

	cfg := config.Get()

	for _, f := range data.Files {
		fileName := filepath.Base(f.Name)

		if err := cfg.ValidateFileAllowed(f.AbsolutePath, f.Size); err != nil {
			continue
		}

		file := types.File{
			TorrentId: t.Id,
			Id:        strconv.Itoa(f.Id),
			Name:      fileName,
			Size:      f.Size,
			Path:      fileName,
		}

		if data.DownloadFinished {
			file.Link = fmt.Sprintf("torbox://%s/%s", t.Id, strconv.Itoa(f.Id))
		}

		t.Files[fileName] = file
	}

	var cleanPath string
	if len(t.Files) > 0 {
		cleanPath = path.Clean(data.Files[0].Name)
	} else {
		cleanPath = path.Clean(data.Name)
	}

	t.OriginalFilename = strings.Split(cleanPath, "/")[0]
	t.Debrid = tb.config.Name
	return nil
}

func (tb *Torbox) CheckStatus(torrent *types.Torrent) (*types.Torrent, error) {
	for {
		err := tb.updateTorrentWithClient(tb.submissionClient(), torrent)
		if errors.Is(err, errNotVisibleYet) {
			time.Sleep(visibilityPoll)
			continue
		}

		if err != nil || torrent == nil {
			return torrent, err
		}

		switch torrent.Status {
		case types.TorrentStatusDownloaded:
			tb.logger.Info().Msgf("Torrent: %s downloaded", torrent.Name)
			return torrent, nil
		case types.TorrentStatusDownloading:
			// Fetched in full but not linkable yet (still uploading to
			// TorBox storage): still processing, not a cache miss.
			if torrent.Progress >= 100 {
				return torrent, nil
			}
			if !torrent.DownloadUncached {
				return torrent, fmt.Errorf("torrent %s: %w", torrent.Name, customerror.TorrentNotCachedError)
			}
			return torrent, nil
		default:
			return torrent, fmt.Errorf("torrent: %s has error", torrent.Name)
		}
	}
}

// errNotVisibleYet: a torrent added moments ago that TorBox cannot find yet.
var errNotVisibleYet = errors.New("torbox: torrent not visible yet")

// visibilityGrace is how long after an add a not-found answer means "not
// listed yet" rather than "gone". The bypass_cache per-id lookup settled about
// 3 s after the add; the list took up to 15 s. Keep it short: the qBittorrent
// add request waits on CheckStatus, and clients give up on it (BookOrbit
// after 20 s).
const visibilityGrace = 12 * time.Second

// visibilityPoll is the wait between lookups inside that window. A var so
// tests can shorten it.
var visibilityPoll = 2 * time.Second

// queuedPrefix marks a Torrent.Id that is a TorBox queued id, not a torrent id.
const queuedPrefix = "queued:"

func (tb *Torbox) getQueued(client *request.Client) ([]queuedItem, error) {
	var res QueuedResponse
	resp, err := tb.doGetWithClient(context.Background(), client, "/api/queued/getqueued", map[string]string{"type": "torrent", "bypass_cache": "true"}, &res)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}
	if res.Data == nil {
		return nil, nil
	}
	return *res.Data, nil
}

// updateQueued resolves a torrent that has no usable torrent id: still in
// TorBox's queue (reported as downloading at 0%), or started since, in which
// case it takes the torrent id and is updated normally.
func (tb *Torbox) updateQueued(client *request.Client, t *types.Torrent) error {
	queuedId, _ := strconv.Atoi(strings.TrimPrefix(t.Id, queuedPrefix))
	queued, err := tb.getQueued(client)
	if err != nil {
		return err
	}
	for _, q := range queued {
		if (queuedId != 0 && q.Id == queuedId) || (t.InfoHash != "" && strings.EqualFold(q.Hash, t.InfoHash)) {
			t.Id = queuedPrefix + strconv.Itoa(q.Id)
			if q.Hash != "" {
				t.InfoHash = q.Hash
			}
			t.Name = cmp.Or(t.Name, q.Name)
			t.Status = types.TorrentStatusDownloading
			t.Progress = 0
			t.Debrid = tb.config.Name
			return nil
		}
	}
	if t.InfoHash == "" {
		return fmt.Errorf("torbox: queued torrent %s not found", t.Id)
	}
	for offset := 0; ; {
		torrents, err := tb.getTorrents(offset)
		if err != nil {
			return err
		}
		if len(torrents) == 0 {
			break
		}
		for _, active := range torrents {
			if strings.EqualFold(active.InfoHash, t.InfoHash) && active.Id != "" {
				if active.Id == t.Id {
					// The list has it but the per-id lookup still 404s (seen for
					// minutes). Take the state from the list entry.
					t.Name = cmp.Or(active.Name, t.Name)
					t.Bytes = active.Bytes
					t.Progress = active.Progress
					t.Status = active.Status
					t.Speed = active.Speed
					t.Seeders = active.Seeders
					t.Filename = cmp.Or(active.Filename, t.Filename)
					t.OriginalFilename = cmp.Or(active.OriginalFilename, t.OriginalFilename)
					t.Files = active.Files
					t.Debrid = tb.config.Name
					return nil
				}
				t.Id = active.Id
				return tb.updateTorrentWithClient(client, t)
			}
		}
		offset += len(torrents)
	}
	return fmt.Errorf("torbox: no active or queued torrent for hash %s", t.InfoHash)
}

func (tb *Torbox) DeleteTorrent(torrentId string) error {
	if after, ok := strings.CutPrefix(torrentId, queuedPrefix); ok {
		id, err := strconv.Atoi(after)
		if err != nil {
			return fmt.Errorf("invalid TorBox queued id %q: %w", torrentId, err)
		}
		payload := map[string]any{"queued_id": id, "operation": "delete"}
		resp, err := tb.doPostJSON("/api/queued/controlqueued", payload, nil)
		if err != nil {
			return err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
		}
		tb.logger.Info().Msgf("Queued torrent %s deleted from Torbox", after)
		return nil
	}
	id, err := strconv.Atoi(torrentId)
	if err != nil {
		return fmt.Errorf("invalid TorBox torrent id %q: %w", torrentId, err)
	}
	payload := struct {
		TorrentID int    `json:"torrent_id"`
		Operation string `json:"operation"`
		All       bool   `json:"all"`
	}{
		TorrentID: id,
		Operation: "delete",
	}

	resp, err := tb.doPostJSON("/api/torrents/controltorrent", payload, nil)
	if err != nil {
		return err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}

	tb.stalledSince.Delete(id)
	tb.logger.Info().Msgf("Torrent %s deleted from Torbox", torrentId)
	return nil
}

func (tb *Torbox) GetDownloadLink(ctx context.Context, id string, file *types.File) (types.DownloadLink, error) {
	return tb.accountsManager.GetDownloadLink(ctx, id, file, tb.fetchDownloadLink)
}

func (tb *Torbox) fetchDownloadLink(ctx context.Context, account *account.Account, id string, file *types.File) (types.DownloadLink, error) {
	query := url.Values{}
	query.Set("token", account.Token)
	query.Set("torrent_id", id)
	query.Set("file_id", file.Id)
	query.Set("redirect", "true")

	downloadURL := fmt.Sprintf("%s/api/torrents/requestdl?%s", tb.Host, query.Encode())

	// Resolve the CDN URL once through the rate-limited client. Streaming the
	// redirect URL makes every range read a requestdl call against the
	// account-wide API limit. An expired CDN URL is refetched like any link;
	// on failure the redirect URL still works.
	client := account.Client()
	if client == nil {
		client = tb.client
	}
	var res DownloadLinksResponse
	resp, err := tb.doGetWithClient(ctx, client, "/api/torrents/requestdl", map[string]string{
		"token":      account.Token,
		"torrent_id": id,
		"file_id":    file.Id,
		"redirect":   "false",
	}, &res)
	if err == nil && resp.StatusCode == http.StatusOK && res.Success && res.Data != nil && strings.HasPrefix(*res.Data, "http") {
		downloadURL = *res.Data
	} else {
		tb.logger.Debug().Err(err).Str("torrent_id", id).Msg("requestdl redirect=false failed, using redirect URL")
	}

	now := time.Now()

	// Always expires
	dl := types.DownloadLink{
		Filename:     file.Name,
		Size:         file.Size,
		Token:        tb.APIKey,
		Link:         file.Link,
		DownloadLink: downloadURL,
		Debrid:       tb.config.Name,
		Id:           file.Id,
		Generated:    now,
		ExpiresAt:    now.Add(tb.autoExpiresLinksAfter),
	}
	return dl, nil
}

func (tb *Torbox) GetTorrents() ([]*types.Torrent, error) {
	offset := 0
	allTorrents := make([]*types.Torrent, 0)

	for {
		torrents, err := tb.getTorrents(offset)
		if err != nil {
			return nil, fmt.Errorf("get TorBox torrents at offset %d: %w", offset, err)
		}
		if len(torrents) == 0 {
			break
		}
		allTorrents = append(allTorrents, torrents...)
		offset += len(torrents)
	}
	return allTorrents, nil
}

func (tb *Torbox) getTorrents(offset int) ([]*types.Torrent, error) {
	var res TorrentsListResponse

	resp, err := tb.doGet("/api/torrents/mylist", map[string]string{
		"bypass_cache": "true",
		"offset":       strconv.Itoa(offset),
	}, &res)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}

	if !res.Success || res.Data == nil {
		return nil, fmt.Errorf("torbox API error: %v", res.Error)
	}

	torrents := make([]*types.Torrent, 0, len(*res.Data))
	cfg := config.Get()

	for _, data := range *res.Data {
		t := &types.Torrent{
			Id:               strconv.Itoa(data.Id),
			Name:             data.Name,
			Bytes:            data.Size,
			Progress:         data.Progress * 100,
			Status:           tb.torrentStatus(&data),
			Speed:            data.DownloadSpeed,
			Seeders:          data.Seeds,
			Filename:         data.Name,
			OriginalFilename: data.Name,
			Debrid:           tb.config.Name,
			Files:            make(map[string]types.File),
			Added:            data.CreatedAt,
			InfoHash:         data.Hash,
		}

		for _, f := range data.Files {
			fileName := filepath.Base(f.Name)
			if err := cfg.ValidateFileAllowed(f.AbsolutePath, f.Size); err != nil {
				continue
			}
			file := types.File{
				TorrentId: t.Id,
				Id:        strconv.Itoa(f.Id),
				Name:      fileName,
				Size:      f.Size,
				Path:      f.Name,
			}

			if data.DownloadFinished {
				file.Link = fmt.Sprintf("torbox://%s/%d", t.Id, f.Id)
			}

			t.Files[fileName] = file
		}

		var cleanPath string
		if len(t.Files) > 0 {
			cleanPath = path.Clean(data.Files[0].Name)
		} else {
			cleanPath = path.Clean(data.Name)
		}
		t.OriginalFilename = strings.Split(cleanPath, "/")[0]

		torrents = append(torrents, t)
	}

	return torrents, nil
}

func (tb *Torbox) fetchDownloadLinks(account *account.Account) ([]types.DownloadLink, error) {
	return []types.DownloadLink{}, nil
}

func (tb *Torbox) RefreshDownloadLinks() error {
	return tb.accountsManager.RefreshLinks(tb.fetchDownloadLinks)
}

func (tb *Torbox) CheckFile(ctx context.Context, infohash, link string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tb.downloadPresentMu.Lock()
	if err := ctx.Err(); err != nil {
		tb.downloadPresentMu.Unlock()
		return err
	}
	if !tb.downloadPresentLoaded {
		if err := tb.loadDownloadPresent(ctx); err != nil {
			tb.downloadPresentMu.Unlock()
			return err
		}
		tb.downloadPresentLoaded = true
	}
	tb.downloadPresentMu.Unlock()

	torrentID := link
	if after, ok := strings.CutPrefix(link, "torbox://"); ok {
		parts := strings.SplitN(after, "/", 2)
		if len(parts) > 0 {
			torrentID = parts[0]
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if present, ok := tb.downloadPresentCache.Load(torrentID); ok {
		if !present.(bool) {
			return customerror.HosterUnavailableError
		}
		return nil
	}
	return customerror.HosterUnavailableError
}

func (tb *Torbox) GetAvailableSlots() (int, error) {
	var accountSlots = 1
	profile, err := tb.GetProfile()
	if err != nil {
		return 0, err
	}

	if slots, ok := planSlots[profile.Type]; ok {
		accountSlots = slots
	}
	return accountSlots, nil
}

func (tb *Torbox) GetProfile() (*types.Profile, error) {
	if tb.Profile != nil {
		return tb.Profile, nil
	}
	var data ProfileResponse

	resp, err := tb.doGet("/api/user/me", map[string]string{"settings": "true"}, &data)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("torbox API error: Status: %d", resp.StatusCode)
	}

	userData := data.Data
	if userData == nil {
		return nil, fmt.Errorf("error getting user profile")
	}

	expiration, err := time.Parse(time.RFC3339, userData.PremiumExpiresAt)
	if err != nil {
		expiration = time.Time{}
	}

	profile := &types.Profile{
		Name:       tb.config.Name,
		Id:         userData.Id,
		Username:   userData.Email,
		Email:      userData.Email,
		Expiration: expiration,
	}

	switch userData.Plan {
	case 1:
		profile.Type = "essential"
	case 2:
		profile.Type = "pro"
	case 3:
		profile.Type = "standard"
	default:
		profile.Type = "free"
	}

	tb.Profile = profile

	return profile, nil
}

func (tb *Torbox) AccountManager() *account.Manager {
	return tb.accountsManager
}

func (tb *Torbox) syncAccount(account *account.Account) error {
	return nil
}

func (tb *Torbox) SyncAccounts() {
	tb.accountsManager.Sync(tb.syncAccount)
}

func (tb *Torbox) deleteDownloadLink(account *account.Account, downloadLink types.DownloadLink) error {
	return nil
}

func (tb *Torbox) DeleteLink(downloadLink types.DownloadLink) error {
	return tb.accountsManager.DeleteDownloadLink(downloadLink, tb.deleteDownloadLink)
}

// SpeedTest measures API latency and download speed using cached links
func (tb *Torbox) SpeedTest(ctx context.Context) types.SpeedTestResult {
	result := types.SpeedTestResult{
		Provider: tb.config.Name,
		TestedAt: time.Now(),
	}

	start := time.Now()
	resp, err := tb.doGet("/api/user/me", nil, nil)
	latency := time.Since(start)

	if err != nil {
		result.Error = fmt.Sprintf("latency test failed: %v", err)
		return result
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.Error = fmt.Sprintf("latency test unexpected status: %d", resp.StatusCode)
		return result
	}
	result.LatencyMs = latency.Milliseconds()

	// Try to measure download speed using a cached link
	current := tb.accountsManager.Current()
	if current == nil {
		return result
	}

	link, found := current.GetRandomLink()
	if !found || link.DownloadLink == "" {
		return result
	}

	// Download first 1MB to measure speed
	const downloadSize = 1 * 1024 * 1024 // 1MB
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.DownloadLink, nil)
	if err != nil {
		return result
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", downloadSize-1))

	downloadStart := time.Now()
	dlResp, err := current.Client().Do(req)
	if err != nil {
		return result
	}
	defer dlResp.Body.Close()

	data, err := io.ReadAll(dlResp.Body)
	downloadDuration := time.Since(downloadStart)

	if err != nil || len(data) == 0 {
		return result
	}

	result.BytesRead = int64(len(data))
	if downloadDuration.Seconds() > 0 {
		result.SpeedMBps = float64(result.BytesRead) / downloadDuration.Seconds() / (1024 * 1024)
	}

	return result
}

func (tb *Torbox) SupportsCheck() bool {
	return true
}
