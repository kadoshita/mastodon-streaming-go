package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/html"
	"golang.org/x/sync/errgroup"
	"golang.org/x/text/unicode/norm"
)

const PERMISSION_VIEW_FEEDS = 0x0000000000100000

type SubscriptionListener struct {
	ID string
	Fn func(SubscriptionListenerMessage)
}

type streamingServer struct {
	serveMux                      http.ServeMux
	subscriberMessageBufferLength int

	pgPool *pgxpool.Pool

	redisClient          *redis.Client
	redisSubscribeClient *redis.Client

	subs map[string]struct {
		callbacks []SubscriptionListener
		pubsub    *redis.PubSub
	}
	subsMu     sync.Mutex
	sessions   map[string]*session
	sessionsMu sync.Mutex

	cleanup   func()
	terminate chan struct{}
}

func newStreamingServer() *streamingServer {
	dbHost := os.Getenv("DB_HOST")
	if dbHost == "" {
		dbHost = "127.0.0.1"
	}
	dbName := os.Getenv("DB_NAME")
	if dbName == "" {
		dbName = "mastodon_development"
	}
	dbPort := os.Getenv("DB_PORT")
	if dbPort == "" {
		dbPort = "5432"
	}
	dbUser := os.Getenv("DB_USER")
	if dbUser == "" {
		dbUser = "postgres"
	}
	dbPassword := os.Getenv("DB_PASS")
	if dbPassword == "" {
		dbPassword = "postgres"
	}

	pool, err := pgxpool.New(context.Background(), "postgres://"+dbUser+":"+dbPassword+"@"+dbHost+":"+dbPort+"/"+dbName)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v\n", err)
	}

	redisHost := os.Getenv("REDIS_HOST")
	if redisHost == "" {
		redisHost = "127.0.0.1"
	}
	redisPort := os.Getenv("REDIS_PORT")
	if redisPort == "" {
		redisPort = "6379"
	}
	redisPassword := os.Getenv("REDIS_PASSWORD")

	redisClient := redis.NewClient(&redis.Options{
		Addr:     redisHost + ":" + redisPort,
		Password: redisPassword,
		DB:       0,
	})
	redisSubscribeClient := redis.NewClient(&redis.Options{
		Addr:     redisHost + ":" + redisPort,
		Password: redisPassword,
		DB:       0,
	})
	ss := &streamingServer{
		pgPool:               pool,
		redisClient:          redisClient,
		redisSubscribeClient: redisSubscribeClient,

		subscriberMessageBufferLength: 16,

		subs: make(map[string]struct {
			callbacks []SubscriptionListener
			pubsub    *redis.PubSub
		}),
		sessions: make(map[string]*session),

		cleanup: func() {
			pool.Close()
			redisClient.Close()
			redisSubscribeClient.Close()
		},
		terminate: make(chan struct{}),
	}
	ss.serveMux.HandleFunc("GET /api/v1/streaming/{suffix...}", ss.handleRequest)

	keepaliveTicker := time.NewTicker(time.Second * 30)
	go func() {
		for {
			select {
			case <-keepaliveTicker.C:
				var tmpSessions map[string]*session
				ss.sessionsMu.Lock()
				tmpSessions = ss.sessions
				ss.sessionsMu.Unlock()

				for _, session := range tmpSessions {
					if !session.isWsAlive {
						log.Printf("Websocket connection is not alive, closing")
						for _, subscription := range session.subscriptions {
							ss.removeSubscription(session, strings.Split(subscription.channelName, ";"))
						}
						ss.sessionsMu.Lock()
						delete(ss.sessions, session.request.accessTokenId)
						ss.sessionsMu.Unlock()
						session.websocket.Close(websocket.StatusNormalClosure, "Server requested closure")
						continue
					}

					session.isWsAlive = false
					err := session.websocket.Ping(context.Background())
					if err != nil {
						log.Printf("Websocket ping error: %v", err)
					}
				}

			case <-ss.terminate:
				keepaliveTicker.Stop()
				return
			}
		}
	}()

	return ss
}

var FALSE_VALUES = []string{"0", "f", "F", "false", "FALSE", "off", "OFF"}

func isTruthy(value string) bool {
	for _, falseValue := range FALSE_VALUES {
		if value == falseValue {
			return false
		}
	}

	return value != ""
}

func channelNameFromPath(r *http.Request) string {
	path := r.URL.Path
	onlyMedia := isTruthy(r.URL.Query().Get("only_media"))

	switch path {
	case "/api/v1/streaming/user":
		return "user"
	case "/api/v1/streaming/user/notification":
		return "user:notification"
	case "/api/v1/streaming/public":
		if onlyMedia {
			return "public:media"
		}
		return "public"
	case "/api/v1/streaming/public/local":
		if onlyMedia {
			return "public:local:media"
		}
		return "public:local"
	case "/api/v1/streaming/public/remote":
		if onlyMedia {
			return "public:remote:media"
		}
		return "public:remote"
	case "/api/v1/streaming/hashtag":
		return "hashtag"
	case "/api/v1/streaming/hashtag/local":
		return "hashtag:local"
	case "/api/v1/streaming/direct":
		return "direct"
	case "/api/v1/streaming/list":
		return "list"
	default:
		return ""
	}
}

type channelNameToIdsParams struct {
	Tag       string `json:"tag"`
	List      string `json:"list"`
	OnlyMedia bool   `json:"only_media"`
}

func (ss *streamingServer) getFeedAccessSettings(kind string, permissions int64) (bool, bool, error) {
	if permissions&PERMISSION_VIEW_FEEDS == 0 {
		return true, true, nil
	}

	var localAccessVar, remoteAccessVar string

	if kind == "hashtag" {
		localAccessVar = "local_topic_feed_access"
		remoteAccessVar = "remote_topic_feed_access"
	} else {
		localAccessVar = "local_live_feed_access"
		remoteAccessVar = "remote_live_feed_access"
	}

	rows, err := ss.pgPool.Query(context.Background(), "SELECT var, value FROM settings WHERE var IN ($1, $2)", localAccessVar, remoteAccessVar)
	if err != nil {
		return false, false, err
	}
	defer rows.Close()

	var localAccess, remoteAccess bool

	for rows.Next() {
		var varName, varValue string
		err := rows.Scan(&varName, &varValue)
		if err != nil {
			return false, false, err
		}

		if varName == localAccessVar {
			localAccess = varValue != "--- disabled\n"
		} else {
			remoteAccess = varValue != "--- disabled\n"
		}
	}

	return localAccess, remoteAccess, nil
}

func isInScope(scopes []string, necessaryScopes []string) bool {
	for _, scope := range scopes {
		for _, necessaryScope := range necessaryScopes {
			if scope == necessaryScope {
				return true
			}
		}
	}

	return false
}

func placeholders(arr []string, shift int) string {
	text := ""
	for i := range arr {
		text = text + "$" + strconv.Itoa(i+1+shift)
		if i < len(arr)-1 {
			text = text + ", "
		}
	}

	return text
}

func (ss *streamingServer) authorizeListAccess(accountId string, listId string) error {
	rows, err := ss.pgPool.Query(context.Background(), "SELECT id, account_id FROM lists WHERE id = $1 AND account_id = $2 LIMIT 1", listId, accountId)
	if err != nil {
		return err
	}
	defer rows.Close()

	values, err := rows.Values()
	if err != nil {
		return err
	}
	if len(values) == 0 {
		return errors.New("List not found")
	}

	return nil
}

func channelsFromUserStream(accountId string, scopes []string) []string {
	arr := []string{"timeline:" + accountId}

	if isInScope(scopes, []string{"read", "read:notifications"}) {
		arr = append(arr, "timeline:"+accountId+":notification")
	}

	return arr
}

func (ss *streamingServer) channelNameToIds(r *StreamingRequest, name string, params channelNameToIdsParams) ([]string, StreamFromOptions, error) {
	resolveFeed := func(feedKind string, channelId string, options map[string]any) ([]string, StreamFromOptions, error) {
		localAccess, remoteAccess, err := ss.getFeedAccessSettings(feedKind, r.permissions)
		if err != nil {
			return nil, StreamFromOptions{}, errors.New("Error getting feed access settings")
		}

		return []string{channelId}, StreamFromOptions{
			filterLocal:    !localAccess,
			filterRemote:   !remoteAccess,
			needsFiltering: options["needsFiltering"].(bool),
		}, nil
	}

	switch name {
	case "user":
		return channelsFromUserStream(r.accountId, r.scopes), StreamFromOptions{needsFiltering: false}, nil
	case "user:notification":
		return []string{"timeline:" + r.accountId + ":notification"}, StreamFromOptions{needsFiltering: false}, nil
	case "public":
		return resolveFeed("public", "timeline:public", map[string]any{
			"needsFiltering": true,
		})
	case "public:local":
		return resolveFeed("public", "timeline:public:local", map[string]any{
			"needsFiltering": true,
		})
	case "public:remote":
		return resolveFeed("public", "timeline:public:remote", map[string]any{
			"needsFiltering": true,
		})
	case "public:media":
		return resolveFeed("public", "timeline:public:media", map[string]any{
			"needsFiltering": true,
		})
	case "public:local:media":
		return resolveFeed("public", "timeline:public:local:media", map[string]any{
			"needsFiltering": true,
		})
	case "public:remote:media":
		return resolveFeed("public", "timeline:public:remote:media", map[string]any{
			"needsFiltering": true,
		})
	case "direct":
		return []string{"timeline:direct:" + r.accountId}, StreamFromOptions{needsFiltering: false}, nil
	case "hashtag":
		if params.Tag == "" {
			return nil, StreamFromOptions{}, errors.New("Missing tag name parameter")
		}

		return resolveFeed("hashtag", "timeline:hashtag:"+normalizeHashtag(params.Tag), map[string]any{
			"needsFiltering": true,
		})
	case "hashtag:local":
		if params.Tag == "" {
			return nil, StreamFromOptions{}, errors.New("Missing tag name parameter")
		}

		return resolveFeed("hashtag", "timeline:hashtag:"+normalizeHashtag(params.Tag)+":local", map[string]any{
			"needsFiltering": true,
		})
	case "list":
		if params.List == "" {
			return nil, StreamFromOptions{}, errors.New("Missing list name parameter")
		}

		err := ss.authorizeListAccess(r.accountId, params.List)
		if err != nil {
			return nil, StreamFromOptions{}, errors.New("Not authorized to stream this list")
		}
		return []string{"timeline:list:" + params.List}, StreamFromOptions{
			needsFiltering: false,
		}, nil
	default:
		return nil, StreamFromOptions{}, errors.New("Unknown stream type")
	}
}

type CacheFilterFilter struct {
	id            string
	title         string
	context       []string
	expires_at    string
	filter_action string
}
type CacheFilter struct {
	keywords   [][]string
	expires_at string
	filter     CacheFilterFilter
	regexp     *regexp.Regexp
}

type ResolvedAccount struct {
	accessTokenId   string
	scopes          []string
	accountId       string
	chosenLanguages []string
	permissions     int64
}

type StreamingRequest struct {
	*http.Request
	accessTokenId   string
	scopes          []string
	accountId       string
	chosenLanguages []string
	permissions     int64
	cachedFilters   map[string]CacheFilter
}

func (ss *streamingServer) accountFromToken(token string, r *http.Request) (*ResolvedAccount, error) {
	rows, err := ss.pgPool.Query(context.Background(), strings.Join([]string{
		"SELECT oauth_access_tokens.id,",
		"oauth_access_tokens.resource_owner_id,",
		"users.account_id,",
		"users.chosen_languages,",
		"oauth_access_tokens.scopes,",
		"COALESCE(user_roles.permissions, 0) AS permissions",
		"FROM oauth_access_tokens",
		"INNER JOIN users ON oauth_access_tokens.resource_owner_id = users.id",
		"INNER JOIN accounts ON accounts.id = users.account_id",
		"LEFT OUTER JOIN user_roles on user_roles.id = users.role_id",
		"WHERE oauth_access_tokens.token = $1",
		"AND oauth_access_tokens.revoked_at IS NULL",
		"AND users.disabled IS FALSE",
		"AND accounts.suspended_at IS NULL LIMIT 1",
	}, " "), token)

	if err != nil {
		log.Printf("Error querying access token: %v", err)
		return nil, errors.New("Invalid access token")
	}

	defer rows.Close()
	var accessTokenId, resourceOwnerId, accountId, scopes string
	var permissions int64
	var chosenLanguages []string

	if rows.Next() {
		err := rows.Scan(&accessTokenId, &resourceOwnerId, &accountId, &chosenLanguages, &scopes, &permissions)
		if err != nil {
			log.Printf("Error scanning access token row: %v", err)
			return nil, errors.New("Invalid access token")
		}
	} else {
		return nil, errors.New("Invalid access token")
	}

	account := &ResolvedAccount{
		accessTokenId:   accessTokenId,
		scopes:          strings.Split(scopes, " "),
		accountId:       accountId,
		chosenLanguages: chosenLanguages,
		permissions:     permissions,
	}
	return account, nil
}

func (ss *streamingServer) accountFromRequest(r *http.Request) (*ResolvedAccount, error) {
	authorization := r.Header.Get("Authorization")
	query := r.URL.Query()
	accessToken := query.Get("access_token")
	if accessToken == "" {
		accessToken = r.Header.Get("sec-websocket-protocol")
	}

	if authorization == "" && accessToken == "" {
		return nil, errors.New("Missing access token")
	}

	var token string
	if authorization != "" {
		tokenRe := regexp.MustCompile(`^Bearer\s*`)
		token = tokenRe.ReplaceAllString(authorization, "")
	} else {
		token = accessToken
	}

	account, err := ss.accountFromToken(token, r)
	if err != nil {
		return nil, err
	}

	return account, nil
}

func (ss *streamingServer) handleRequest(w http.ResponseWriter, r *http.Request) {
	log.Printf("Received request: %s %s", r.Method, r.URL.Path)
	suffix := r.PathValue("suffix")
	log.Printf("Received request for suffix: %s", suffix)

	if suffix == "health" {
		w.Header().Add("Content-Type", "text/plain")
		w.Header().Add("Cache-Control", "private, no-store")
		w.Header().Add("X-Request-Id", uuid.New().String())
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
		return
	}

	if r.Header.Get("Upgrade") == "websocket" {
		resolvedAccount, err := ss.accountFromRequest(r)

		if err != nil {
			w.Header().Add("Connection", "close")
			w.Header().Add("Content-Type", "text/plain")
			w.Header().Add("Content-Length", "0")
			w.Header().Add("X-Error-Message", err.Error())
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		streamingRequest := &StreamingRequest{
			Request:         r,
			accessTokenId:   resolvedAccount.accessTokenId,
			scopes:          resolvedAccount.scopes,
			accountId:       resolvedAccount.accountId,
			chosenLanguages: resolvedAccount.chosenLanguages,
			permissions:     resolvedAccount.permissions,
			cachedFilters:   make(map[string]CacheFilter),
		}

		err = ss.onConnection(w, streamingRequest)
		if err != nil {
			log.Printf("Websocket connection error: %v", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}

		return
	}

	/** authenticationMiddleware **/
	if r.Method == "OPTIONS" {
		return
	}

	channelName := channelNameFromPath(r)
	if channelName == "" {
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}

	resolvedAccount, err := ss.accountFromRequest(r)

	if err != nil {
		w.Header().Add("Content-Type", "application/json")
		body, err := json.Marshal(map[string]string{"error": err.Error()})
		if err != nil {
			log.Printf("Error marshalling error response: %v", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
		}
		w.Write(body)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	streamingRequest := &StreamingRequest{
		Request:         r,
		accessTokenId:   resolvedAccount.accessTokenId,
		scopes:          resolvedAccount.scopes,
		accountId:       resolvedAccount.accountId,
		chosenLanguages: resolvedAccount.chosenLanguages,
		permissions:     resolvedAccount.permissions,
		cachedFilters:   make(map[string]CacheFilter),
	}
	err = checkScopes(streamingRequest, channelName)
	if err != nil {
		w.Header().Add("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		body, err := json.Marshal(map[string]string{"error": err.Error()})
		if err != nil {
			log.Printf("Error marshalling error response: %v", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
		}
		w.Write(body)
		return
	}

	/** GET /api/v1/streaming/*splat **/
	var query channelNameToIdsParams
	channelIds, options, err := ss.channelNameToIds(streamingRequest, channelName, query)
	if err != nil {
		var statusCode int
		var errorMessage string

		log.Printf("Eventsource subscription error: %v", err)

		w.Header().Add("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		body, err := json.Marshal(map[string]string{"error": errorMessage})
		if err != nil {
			log.Printf("Error marshalling error response: %v", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
		}
		w.Write(body)
		return
	}

	onSend, err := streamToHttp(w, r)
	if err != nil {
		log.Printf("Error setting up eventsource: %v", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	onEnd := ss.streamHttpEnd(r, ss.subscriptionHeartbeat(channelIds))

	ss.streamFrom(channelIds, streamingRequest, onSend, onEnd, "eventsource", options)
}

func (ss *streamingServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ss.serveMux.ServeHTTP(w, r)
}

type subscriber struct {
	msgs                      chan []byte
	closeSlow                 func()
	subscriptionHeartbeatStop chan struct{}
}

type subscription struct {
	channelName   string
	listener      SubscriptionListener
	stopHeartbeat func()
}

type session struct {
	websocket     *websocket.Conn
	isWsAlive     bool
	request       *StreamingRequest
	logger        *log.Logger
	subscriptions map[string]subscription
}

func checkScopes(r *StreamingRequest, channelName string) error {
	requiredScopes := []string{"read"}

	if channelName == "user:notification" {
		requiredScopes = append(requiredScopes, "read:notifications")
	} else {
		requiredScopes = append(requiredScopes, "read:statuses")
	}

	if r.scopes != nil {
		for _, scope := range requiredScopes {
			if slices.Contains(r.scopes, scope) {
				return nil
			}
		}
	}

	return errors.New("Access token does not have the required scopes")
}

func streamToWs(session *session, streamName []string) func(event string, payload []byte) {
	return func(event string, payload []byte) {
		if session.isWsAlive == false {
			log.Printf("Tried writing to closed socket")
			return
		}

		message := map[string]any{
			"stream":  streamName,
			"event":   event,
			"payload": string(payload),
		}

		var buf bytes.Buffer
		encoder := json.NewEncoder(&buf)
		encoder.SetEscapeHTML(false)
		err := encoder.Encode(message)
		if err != nil {
			log.Printf("Failed to encode message: %v", err)
			return
		}
		messageJson := bytes.TrimRight(buf.Bytes(), "\n")

		err = writeWithTimeout(context.Background(), time.Second*5, session.websocket, messageJson)
		if err != nil {
			log.Printf("Failed to send to websocket: %v", err)
		}
	}
}

func streamNameFromChannelName(channelName string, params channelNameToIdsParams) []string {
	if channelName == "list" && params.List != "" {
		return []string{channelName, params.List}
	} else if slices.Contains([]string{"hashtag", "hashtag:local"}, channelName) && params.Tag != "" {
		return []string{channelName, params.Tag}
	} else {
		return []string{channelName}
	}
}

func (ss *streamingServer) subscribeWebsocketToChannel(session *session, channelName string, params channelNameToIdsParams) error {
	err := checkScopes(session.request, channelName)
	if err != nil {
		log.Printf("Websocket subscription error: %v", err)
		if session.isWsAlive {
			message := map[string]any{
				"error":  err.Error(),
				"status": http.StatusForbidden,
			}
			messageJson, err := json.Marshal(message)
			if err != nil {
				log.Printf("Failed to marshal error message: %v", err)
				return err
			}
			err = writeWithTimeout(context.Background(), time.Second*5, session.websocket, messageJson)
			if err != nil {
				log.Printf("Failed to send error message to websocket: %v", err)
			}
		}
		return err
	}

	channelIds, options, err := ss.channelNameToIds(session.request, channelName, params)
	if err != nil {
		log.Printf("Websocket subscription error: %v", err)
		if session.isWsAlive {
			message := map[string]any{
				"error":  err.Error(),
				"status": http.StatusForbidden,
			}
			messageJson, err := json.Marshal(message)
			if err != nil {
				log.Printf("Failed to marshal error message: %v", err)
				return err
			}
			err = writeWithTimeout(context.Background(), time.Second*5, session.websocket, messageJson)
			if err != nil {
				log.Printf("Failed to send error message to websocket: %v", err)
			}
		}
		return err
	}

	for k := range session.subscriptions {
		if k == strings.Join(channelIds, ";") {
			return nil
		}
	}

	onSend := streamToWs(session, streamNameFromChannelName(channelName, params))
	stopHeartbeat := ss.subscriptionHeartbeat(channelIds)
	listener := ss.streamFrom(channelIds, session.request, onSend, nil, "websocket", options)

	session.subscriptions[strings.Join(channelIds, ";")] = subscription{
		channelName:   channelName,
		listener:      SubscriptionListener{ID: uuid.New().String(), Fn: listener},
		stopHeartbeat: stopHeartbeat,
	}

	return nil
}

func (ss *streamingServer) removeSubscription(session *session, channelIds []string) {
	log.Printf("Ending stream channelIds: %v accountId: %s", channelIds, session.request.accountId)

	for k, subscription := range session.subscriptions {
		if k == strings.Join(channelIds, ";") {
			for _, channelId := range channelIds {
				ss.unsubscribe(channelId, subscription.listener)
			}
			subscription.stopHeartbeat()
			delete(session.subscriptions, k)
		}
	}
}

func (ss *streamingServer) unsubscribeWebsocketFromChannel(session *session, channelName string, params channelNameToIdsParams) error {
	channelIds, _, err := ss.channelNameToIds(session.request, channelName, params)
	if err != nil {
		log.Printf("Websocket unsubscribe error: %v", err)
		if session.isWsAlive {
			message := map[string]any{
				"error":  err.Error(),
				"status": http.StatusForbidden,
			}
			messageJson, err := json.Marshal(message)
			if err != nil {
				log.Printf("Failed to marshal error message: %v", err)
				return err
			}
			err = writeWithTimeout(context.Background(), time.Second*5, session.websocket, messageJson)
			if err != nil {
				log.Printf("Failed to send error message to websocket: %v", err)
			}
		}
		return err
	}

	ss.removeSubscription(session, channelIds)

	return nil
}

func createSystemMessageListener(r *StreamingRequest, eventHandlers map[string]func()) func(SubscriptionListenerMessage) {
	return func(message SubscriptionListenerMessage) {
		if message.Event == "" {
			return
		}

		event := message.Event

		if event == "kill" {
			eventHandlers["onKill"]()
		} else if event == "filters_changed" {
			r.cachedFilters = nil
		}
	}
}

func (ss *streamingServer) subscribeWebsocketToSystemChannel(session *session) {
	accessTokenChannelId := "timeline:access_token:" + session.request.accessTokenId
	systemChannelId := "timeline:system:" + session.request.accountId

	listener := createSystemMessageListener(session.request, map[string]func(){
		"onKill": func() {
			session.websocket.Close(websocket.StatusNormalClosure, "Server requested closure")
		},
	})

	ss.subscribe(accessTokenChannelId, listener)
	ss.subscribe(systemChannelId, listener)

	session.subscriptions[accessTokenChannelId] = subscription{
		channelName:   "system",
		listener:      SubscriptionListener{ID: uuid.New().String(), Fn: listener},
		stopHeartbeat: func() {},
	}
	session.subscriptions[systemChannelId] = subscription{
		channelName:   "system",
		listener:      SubscriptionListener{ID: uuid.New().String(), Fn: listener},
		stopHeartbeat: func() {},
	}
}

type websocketMessage struct {
	Type      string `json:"type"`
	Stream    string `json:"stream"`
	Tag       string `json:"tag"`
	List      string `json:"list"`
	OnlyMedia bool   `json:"only_media"`
}

func (ss *streamingServer) onConnection(w http.ResponseWriter, r *StreamingRequest) error {
	session := &session{
		websocket:     nil,
		isWsAlive:     true,
		request:       r,
		logger:        log.Default(),
		subscriptions: make(map[string]subscription),
	}

	protocol := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Protocol"))
	acceptOpts := &websocket.AcceptOptions{
		OnPongReceived: func(ctx context.Context, payload []byte) {
			session.isWsAlive = true
		},
	}
	if protocol != "" {
		acceptOpts.Subprotocols = []string{protocol}
	}
	c, err := websocket.Accept(w, r.Request, acceptOpts)
	if err != nil {
		log.Printf("Websocket accept error: %v, %v", err, websocket.CloseStatus(err))
		return err
	}

	session.websocket = c

	ss.sessionsMu.Lock()
	ss.sessions[r.accessTokenId] = session
	ss.sessionsMu.Unlock()

	defer func() {
		for _, subscription := range session.subscriptions {
			ss.removeSubscription(session, strings.Split(subscription.channelName, ";"))
		}
		ss.sessionsMu.Lock()
		delete(ss.sessions, session.request.accessTokenId)
		ss.sessionsMu.Unlock()
	}()

	ss.subscribeWebsocketToSystemChannel(session)

	query := r.URL.Query()
	if query.Get("stream") != "" {
		ss.subscribeWebsocketToChannel(session, query.Get("stream"), channelNameToIdsParams{
			Tag:       query.Get("tag"),
			List:      query.Get("list"),
			OnlyMedia: query.Get("only_media") == "true",
		})
	}

	for {
		messageType, data, err := c.Read(context.Background())
		if err != nil {
			log.Printf("Websocket read error: %v status: %d", err, websocket.CloseStatus(err))
			break
		}

		if messageType == websocket.MessageBinary {
			log.Printf("Received binary data, closing connection")
			c.Close(websocket.StatusNormalClosure, "The mastodon streaming server does not support binary messages")
			break
		}

		var msg websocketMessage
		err = json.Unmarshal(data, &msg)
		if err != nil {
			log.Printf("Websocket message unmarshal error: %v", err)
			continue
		}

		params := channelNameToIdsParams{
			Tag:       msg.Tag,
			List:      msg.List,
			OnlyMedia: msg.OnlyMedia,
		}

		if msg.Type == "subscribe" {
			ss.subscribeWebsocketToChannel(session, msg.Stream, params)
		} else if msg.Type == "unsubscribe" {
			ss.unsubscribeWebsocketFromChannel(session, msg.Stream, params)
		}
	}

	return nil
}

func (ss *streamingServer) onRedisMessage(channel string, message string) {
	log.Printf("New message on channel %s", channel)

	ss.subsMu.Lock()
	sub, ok := ss.subs[channel]
	ss.subsMu.Unlock()
	if !ok {
		return
	}

	subscriptionListenerMessage := SubscriptionListenerMessage{}
	err := json.Unmarshal([]byte(message), &subscriptionListenerMessage)
	if err != nil {
		log.Printf("Error unmarshalling message: %v", err)
		return
	}
	for _, cb := range sub.callbacks {
		cb.Fn(subscriptionListenerMessage)
	}
}

func (ss *streamingServer) subscribe(channel string, callback func(SubscriptionListenerMessage)) {
	log.Printf("Adding listener for %s", channel)

	ss.subsMu.Lock()
	sub, exists := ss.subs[channel]
	if !exists {
		sub = struct {
			callbacks []SubscriptionListener
			pubsub    *redis.PubSub
		}{
			callbacks: []SubscriptionListener{},
			pubsub:    nil,
		}
		ss.subs[channel] = sub
	}
	subscribersCount := len(sub.callbacks)
	ss.subsMu.Unlock()

	if subscribersCount == 0 {
		log.Printf("Subscribe %s", channel)

		pubsub := ss.redisSubscribeClient.Subscribe(context.Background(), channel)
		go func() {
			defer pubsub.Close()
			for msg := range pubsub.Channel() {
				ss.onRedisMessage(msg.Channel, msg.Payload)
			}
		}()
		ss.subsMu.Lock()
		sub := ss.subs[channel]
		sub.pubsub = pubsub
		ss.subs[channel] = sub
		ss.subsMu.Unlock()
	}

	ss.subsMu.Lock()
	ss.subs[channel] = struct {
		callbacks []SubscriptionListener
		pubsub    *redis.PubSub
	}{
		callbacks: append(ss.subs[channel].callbacks, SubscriptionListener{ID: uuid.New().String(), Fn: callback}),
		pubsub:    ss.subs[channel].pubsub,
	}
	ss.subsMu.Unlock()
}

func (ss *streamingServer) unsubscribe(channel string, callback SubscriptionListener) {
	log.Printf("Removing listener for %s", channel)

	ss.subsMu.Lock()
	sub, exists := ss.subs[channel]
	if !exists {
		ss.subsMu.Unlock()
		return
	}
	ss.subsMu.Unlock()

	var newSubs struct {
		callbacks []SubscriptionListener
		pubsub    *redis.PubSub
	}
	for _, cb := range sub.callbacks {
		if cb.ID != callback.ID {
			newSubs.callbacks = append(newSubs.callbacks, cb)
		}
	}
	newSubs.pubsub = sub.pubsub

	ss.subsMu.Lock()
	ss.subs[channel] = newSubs
	ss.subsMu.Unlock()

	subscribersCount := len(newSubs.callbacks)
	if subscribersCount == 0 {
		log.Printf("Unsubscribe %s", channel)

		if sub.pubsub != nil {
			err := sub.pubsub.Unsubscribe(context.Background(), channel)
			if err != nil {
				log.Printf("Error unsubscribing from Redis channel %s: %v", channel, err)
			}
			sub.pubsub.Close()
		}
		delete(ss.subs, channel)
	}
}

type StreamFromOptions struct {
	needsFiltering bool
	filterLocal    bool
	filterRemote   bool
}

type SubscriptionListenerMessagePayloadAccount struct {
	Id       string `json:"id"`
	Username string `json:"username"`
	Acct     string `json:"acct"`
}
type SubscriptionListenerMessagePayloadMention struct {
	Id string `json:"id"`
}
type FilterResult struct {
	filter           CacheFilterFilter
	keywords_matches []string
	status_matches   []string
}

type SubscriptionListenerMessagePayloadPollOption struct {
	Title string `json:"title"`
}
type SubscriptionListenerMessagePayloadPoll struct {
	Options []SubscriptionListenerMessagePayloadPollOption `json:"options"`
}
type SubscriptionListenerMessagePayloadMediaAttachment struct {
	Description string `json:"description"`
}
type SubscriptionListenerMessagePayload struct {
	Id               string                                              `json:"id"`
	Account          SubscriptionListenerMessagePayloadAccount           `json:"account"`
	Language         string                                              `json:"language"`
	Mentions         []SubscriptionListenerMessagePayloadMention         `json:"mentions"`
	Filtered         []FilterResult                                      `json:"filtered"`
	SpoilerText      string                                              `json:"spoiler_text"`
	Content          string                                              `json:"content"`
	Poll             *SubscriptionListenerMessagePayloadPoll             `json:"poll"`
	MediaAttachments []SubscriptionListenerMessagePayloadMediaAttachment `json:"media_attachments"`
}
type SubscriptionListenerMessage struct {
	Event   string                             `json:"event"`
	Payload SubscriptionListenerMessagePayload `json:"payload"`
}

type Filter struct {
	id            string
	title         string
	context       []string
	expires_at    string
	filter_action int
	keyword       string
	whole_word    string
	regexp        *regexp.Regexp
}

func (ss *streamingServer) streamFrom(channelIds []string, r *StreamingRequest, output func(event string, payload []byte), attachCloseHandler func(channelIds []string, listener SubscriptionListener), destinationType string, options StreamFromOptions) func(SubscriptionListenerMessage) {
	log.Printf("Starting stream channels: %v accountId: %s", channelIds, r.accountId)

	transmit := func(event string, payload SubscriptionListenerMessagePayload) {
		log.Printf("Transmitting %s to %s", event, r.accountId)
		jsonPayload, err := json.Marshal(payload)
		if err != nil {
			log.Printf("Error marshalling payload: %v", err)
			return
		}
		output(event, jsonPayload)
	}

	listener := func(message SubscriptionListenerMessage) {
		event := message.Event
		payload := message.Payload

		if !options.needsFiltering || (event != "update" && event != "status.update") {
			transmit(event, payload)
			return
		}

		localPayload := message.Payload.Account.Username == message.Payload.Account.Acct
		if localPayload {
			if options.filterLocal {
				log.Printf("Message %s filtered by feed settings", payload.Id)
				return
			}
		} else {
			if options.filterRemote {
				log.Printf("Message %s filtered by feed settings", payload.Id)
				return
			}
		}

		if !slices.Contains(r.chosenLanguages, payload.Language) {
			log.Printf("Message %s filtered by language (%s)", payload.Id, payload.Language)
			return
		}

		if r.accountId == "" {
			transmit(event, payload)
			return
		}

		targetAccountIds := []string{payload.Account.Id}
		for _, mention := range payload.Mentions {
			targetAccountIds = append(targetAccountIds, mention.Id)
		}
		accountDomain := strings.Split(payload.Account.Acct, "@")[1]

		var accountBlockOrMuteFound bool
		var domainBlockFound bool
		var filters []Filter

		g, ctx := errgroup.WithContext(context.Background())
		g.Go(func() error {
			var args []any = []any{r.accountId, payload.Account.Id}
			for _, id := range targetAccountIds {
				args = append(args, id)
			}
			rows, err := ss.pgPool.Query(ctx, strings.Join([]string{
				"SELECT 1 FROM blocks",
				"WHERE (account_id = $1 AND target_account_id IN (" + placeholders(targetAccountIds, 2) + "))",
				"OR (account_id = $2 AND target_account_id = $1)",
				"UNION SELECT 1 FROM mutes",
				"WHERE account_id = $1 AND target_account_id IN (" + placeholders(targetAccountIds, 2) + ")"}, " "),
				args...)
			if err != nil {
				return err
			}
			defer rows.Close()

			if rows.Next() {
				accountBlockOrMuteFound = true
			}
			return nil
		})

		g.Go(func() error {
			if accountDomain != "" {
				rows, err := ss.pgPool.Query(ctx, strings.Join([]string{
					"SELECT 1 FROM account_domain_blocks",
					"WHERE account_id = $1 AND domain = $2",
				}, " "), r.accountId, accountDomain)
				if err != nil {
					return err
				}
				defer rows.Close()

				if rows.Next() {
					domainBlockFound = true
				}
			}
			return nil
		})

		g.Go(func() error {
			if payload.Filtered == nil && r.cachedFilters == nil {
				rows, err := ss.pgPool.Query(ctx, strings.Join([]string{
					"SELECT filter.id AS id,",
					"filter.phrase AS title,",
					"filter.context AS context,",
					"filter.expires_at AS expires_at,",
					"filter.action AS filter_action,",
					"keyword.keyword AS keyword,",
					"keyword.whole_word AS whole_word",
					"FROM custom_filter_keywords keyword",
					"JOIN custom_filters filter",
					"ON keyword.custom_filter_id = filter.id",
					"WHERE filter.account_id = $1",
					"AND ( filter.expires_at IS NULL OR filter.expires_at > NOW())",
				}, " "), r.accountId)
				if err != nil {
					return err
				}
				defer rows.Close()

				for rows.Next() {
					var filter Filter
					err := rows.Scan(&filter.id,
						&filter.title,
						&filter.context,
						&filter.expires_at,
						&filter.filter_action,
						&filter.keyword,
						&filter.whole_word)
					if err != nil {
						return err
					}
					filters = append(filters, filter)
				}
			}
			return nil
		})

		err := g.Wait()
		if err != nil {
			log.Printf("Error checking blocks, mutes, or filters: %v", err)
			return
		}

		if accountBlockOrMuteFound || domainBlockFound {
			return
		}

		if payload.Filtered != nil {
			transmit(event, payload)
			return
		}

		if r.cachedFilters == nil {
			r.cachedFilters = make(map[string]CacheFilter)
			cache := make(map[string]CacheFilter)
			for _, filter := range filters {
				cacheHit := false
				for key := range cache {
					if key == filter.id {
						cacheHit = true
						break
					}
				}
				if cacheHit {
					f := cache[filter.id]
					f.keywords = append(f.keywords, []string{filter.keyword, filter.whole_word})
					cache[filter.id] = f
				} else {
					cache[filter.id] = CacheFilter{
						keywords:   [][]string{[]string{filter.keyword, filter.whole_word}},
						expires_at: filter.expires_at,
						filter: struct {
							id            string
							title         string
							context       []string
							expires_at    string
							filter_action string
						}{
							id:            filter.id,
							title:         filter.title,
							context:       filter.context,
							expires_at:    filter.expires_at,
							filter_action: []string{"warn", "hide"}[filter.filter_action],
						},
					}
				}
				r.cachedFilters = cache

				for key := range r.cachedFilters {
					var keywords []string
					for _, k := range r.cachedFilters[key].keywords {
						keyword := k[0]
						wholeWord := k[1]
						expr := strings.ReplaceAll(keyword, `/[.*+?^${}()|[\]\\]/g`, `\\$&`)
						if wholeWord != "" {
							re1 := regexp.MustCompile(`/^[\w]/`)
							re2 := regexp.MustCompile(`/[\w]$/`)
							if re1.MatchString(expr) {
								expr = `\\b${expr}`
							}
							if re2.MatchString(expr) {
								expr = `${expr}\\b`
							}
						}

						keywords = append(keywords, expr)
					}

					tmp := r.cachedFilters[key]
					tmp.regexp = regexp.MustCompile(`(?i)` + strings.Join(keywords, "|"))
					r.cachedFilters[key] = tmp
				}
			}
		}

		if r.cachedFilters != nil {
			var status = payload
			contents := []string{
				status.SpoilerText,
				status.Content,
			}
			if status.Poll != nil {
				for _, option := range status.Poll.Options {
					contents = append(contents, option.Title)
				}
			}

			for _, att := range status.MediaAttachments {
				contents = append(contents, att.Description)
			}

			result := strings.Join(contents, "\n\n")
			brRegex := regexp.MustCompile(`/<br\s*\/?>`)
			result = brRegex.ReplaceAllString(result, "\n")
			searchableContent := strings.ReplaceAll(result, "</p><p>", "\n\n")
			nodes, err := html.ParseFragment(strings.NewReader(searchableContent), nil)
			if err != nil {
				log.Printf("Error parsing HTML: %v", err)
				return
			}
			var resultBuilder strings.Builder
			var traverse func(*html.Node)
			traverse = func(n *html.Node) {
				if n.Type == html.TextNode {
					resultBuilder.WriteString(n.Data)
				}

				for child := n.FirstChild; child != nil; child = child.NextSibling {
					traverse(child)
				}
			}
			for _, node := range nodes {
				traverse(node)
			}
			searchableTextContent := resultBuilder.String()

			now := time.Now()

			var filterResults []FilterResult
			for _, cachedFilter := range r.cachedFilters {
				expiresAt, err := time.Parse(time.RFC3339, cachedFilter.expires_at)
				if err != nil {
					log.Printf("Error parsing filter expiration time: %v", err)
					continue
				}

				if expiresAt.Before(now) {
					continue
				}
				if searchableTextContent == "" {
					continue
				}

				keywords_matches := cachedFilter.regexp.FindAllString(searchableTextContent, -1)
				if len(keywords_matches) > 0 {
					filterResults = append(filterResults, struct {
						filter           CacheFilterFilter
						keywords_matches []string
						status_matches   []string
					}{
						filter:           cachedFilter.filter,
						keywords_matches: keywords_matches,
						status_matches:   []string{searchableTextContent},
					})
				}
			}

			payload.Filtered = filterResults
			transmit(event, payload)
		} else {
			transmit(event, payload)
		}
	}

	for _, channelId := range channelIds {
		ss.subscribe(channelId, listener)
	}

	if attachCloseHandler != nil {
		attachCloseHandler(channelIds, SubscriptionListener{ID: uuid.New().String(), Fn: listener})
	}

	return listener
}

func streamToHttp(w http.ResponseWriter, r *http.Request) (func(event string, payload []byte), error) {
	channelName := channelNameFromPath(r)
	log.Printf("Streaming to HTTP for channel: %s", channelName)

	w.Header().Add("Content-Type", "text/event-stream")
	w.Header().Add("Cache-Control", "private, no-store")
	w.Header().Add("Transfer-Encoding", "chunked")
	w.Write([]byte(":)\n"))

	ctx := r.Context()
	heartbeatTicker := time.NewTicker(15 * time.Second)
	flusher, ok := w.(http.Flusher)
	if !ok {
		log.Printf("ResponseWriter does not implement http.Flusher")
		http.Error(w, "Streaming unsupported!", http.StatusInternalServerError)
		return nil, errors.New("ResponseWriter does not implement http.Flusher")
	}

	var writeMu sync.Mutex
	heartbeat := func() {
		for {
			select {
			case <-heartbeatTicker.C:
				writeMu.Lock()
				w.Write([]byte(":thump\n\n"))
				writeMu.Unlock()
				flusher.Flush()
			case <-ctx.Done():
				heartbeatTicker.Stop()
				return
			}
		}
	}
	go heartbeat()

	return func(event string, payload []byte) {
		writeMu.Lock()
		w.Write([]byte("event: " + event + "\n"))
		w.Write([]byte("data: " + string(payload) + "\n\n"))
		flusher.Flush()
		writeMu.Unlock()
	}, nil
}

func (ss *streamingServer) streamHttpEnd(r *http.Request, closeHander func()) func([]string, SubscriptionListener) {
	ctx := r.Context()

	return func(ids []string, listener SubscriptionListener) {
		go func() {
			<-ctx.Done()
			for _, id := range ids {
				ss.unsubscribe(id, listener)
			}

			closeHander()
		}()
	}
}

func (ss *streamingServer) subscriptionHeartbeat(channels []string) func() {
	interval := 6 * 60

	tellSubscribed := func() {
		for _, channel := range channels {
			ss.redisClient.Set(context.Background(), "subscribed:"+channel, "1", time.Duration(interval*3)*time.Second)
		}
	}

	tellSubscribed()

	var heartbeatStop = make(chan struct{})
	ticker := time.NewTicker(time.Duration(interval) * time.Second)
	go func() {
		for {
			select {
			case <-ticker.C:
				tellSubscribed()
			case <-heartbeatStop:
				ticker.Stop()
				return
			}
		}
	}()

	return func() {
		ticker.Stop()
		heartbeatStop <- struct{}{}
	}
}

func writeWithTimeout(ctx context.Context, timeout time.Duration, c *websocket.Conn, msg []byte) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return c.Write(ctx, websocket.MessageText, msg)
}

const NON_ASCII_CHARS = "ÀÁÂÃÄÅàáâãäåĀāĂăĄąÇçĆćĈĉĊċČčÐðĎďĐđÈÉÊËèéêëĒēĔĕĖėĘęĚěĜĝĞğĠġĢģĤĥĦħÌÍÎÏìíîïĨĩĪīĬĭĮįİıĴĵĶķĸĹĺĻļĽľĿŀŁłÑñŃńŅņŇňŉŊŋÒÓÔÕÖØòóôõöøŌōŎŏŐőŔŕŖŗŘřŚśŜŝŞşŠšſŢţŤťŦŧÙÚÛÜùúûüŨũŪūŬŭŮůŰűŲųŴŵÝýÿŶŷŸŹźŻżŽž"
const EQUIVALENT_ASCII_CHARS = "AAAAAAaaaaaaAaAaAaCcCcCcCcCcDdDdDdEEEEeeeeEeEeEeEeEeGgGgGgGgHhHhIIIIiiiiIiIiIiIiIiJjKkkLlLlLlLlLlNnNnNnNnnNnOOOOOOooooooOoOoOoRrRrRrSsSsSsSssTtTtTtUUUUuuuuUuUuUuUuUuUuWwYyyYyYZzZzZz"

var FOLDTOASCII_REGEX = regexp.MustCompile(strings.Join(strings.Split(NON_ASCII_CHARS, ""), "|"))

func foldToASCII(str string) string {
	return FOLDTOASCII_REGEX.ReplaceAllStringFunc(str, func(match string) string {
		index := strings.Index(NON_ASCII_CHARS, match)
		if index >= 0 && index < len(EQUIVALENT_ASCII_CHARS) {
			return string(EQUIVALENT_ASCII_CHARS[index])
		}
		return match
	})
}

var normalizeHashtagRegex = regexp.MustCompile(`[^\p{L}\p{N}_\x{00b7}\x{200c}]`)

func normalizeHashtag(str string) string {
	return normalizeHashtagRegex.ReplaceAllString(foldToASCII(strings.ToLower(norm.NFKC.String(str))), "")
}

func writeTimeout(ctx context.Context, timeout time.Duration, c *websocket.Conn, msg []byte) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return c.Write(ctx, websocket.MessageText, msg)
}
