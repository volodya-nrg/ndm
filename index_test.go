package ndm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/phayes/freeport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerWithQueueRequests(t *testing.T) {
	t.Parallel()

	const (
		schemeHTTP     = "http"
		defaultTimeout = 3 * time.Second
	)

	port, err := freeport.GetFreePort()
	require.NoError(t, err)

	var (
		portStr    = strconv.Itoa(port)
		addr       = ":" + portStr
		httpClient = http.Client{
			Timeout: 10 * time.Second,
		}
		storage       []string
		waiters       []chan string
		mu            = sync.RWMutex{}
		fnHTTPRequest = func(
			ctx context.Context,
			client *http.Client,
			method string,
			u url.URL,
			body []byte,
			headers map[string]string,
		) (int, []byte, error) {
			req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
			if err != nil {
				return 0, nil, fmt.Errorf("failed to create request: %w", err)
			}

			req.Header.Set("Content-Type", "application/x-www-form-urlencoded") // default

			for k, v := range headers {
				req.Header.Set(k, v)
			}

			resp, err := client.Do(req)
			if err != nil {
				return 0, nil, fmt.Errorf("failed to execute request: %w", err)
			}

			defer func() {
				if err = resp.Body.Close(); err != nil {
					slog.ErrorContext(ctx, "failed to close response body", slog.String("error", err.Error()))
				}
			}()

			bodyBytes, err := io.ReadAll(resp.Body) // cut data (once)
			if err != nil {
				return 0, nil, fmt.Errorf("failed to read response body: %w", err)
			}

			return resp.StatusCode, bodyBytes, nil
		}
		uDef = url.URL{
			Scheme: schemeHTTP,
			Host:   addr,
			Path:   "queue",
		}
		uTimeout = url.URL{
			Scheme:   schemeHTTP,
			Host:     addr,
			Path:     "queue",
			RawQuery: "timeout=1s",
		}
		reqDataSl = []string{"a", "b", "c"}
		mux       = http.NewServeMux()
		srv       = http.Server{
			Addr:    addr,
			Handler: mux,
		}
	)

	mux.HandleFunc("/queue", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			vRaw := r.FormValue("v")
			v := strings.TrimSpace(vRaw)

			if v == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			mu.Lock()
			defer mu.Unlock()

			if len(waiters) > 0 {
				waiter := waiters[0]
				waiters = waiters[1:]
				waiter <- v
				close(waiter)
			} else {
				storage = append(storage, v)
			}

			return
		} else if r.Method == http.MethodGet {
			mu.RLock()
			l := len(storage)
			mu.RUnlock()

			if l > 0 {
				mu.RLock()
				v := storage[0]
				mu.RUnlock()

				if _, err = w.Write([]byte(v)); err != nil {
					w.WriteHeader(http.StatusInternalServerError)
				} else {
					mu.Lock()
					storage = storage[1:]
					mu.Unlock()
				}

				return
			}

			ctxTimeout := defaultTimeout

			vRaw := r.URL.Query().Get("timeout")
			if v := strings.TrimSpace(vRaw); v != "" {
				d, err := time.ParseDuration(v)
				if err != nil {
					http.Error(w, fmt.Sprintf("failed to parse timeout: %s", v), http.StatusBadRequest)
					return
				}

				ctxTimeout = d
			}

			ctx, cancel := context.WithTimeout(t.Context(), ctxTimeout)
			defer cancel()

			waiter := make(chan string)

			mu.Lock()
			waiters = append(waiters, waiter)
			mu.Unlock()

			for {
				select {
				case <-ctx.Done():
					w.WriteHeader(http.StatusNotFound)
					for k, v := range waiters { // !
						if v == waiter {
							mu.Lock()
							waiters = append(waiters[:k], waiters[k+1:]...)
							mu.Unlock()
						}
					}
					return
				case v, isOpen := <-waiter:
					if !isOpen {
						return
					}
					if _, err = w.Write([]byte(v)); err != nil {
						w.WriteHeader(http.StatusInternalServerError)
					}
					return
				}
			}
		}

		w.WriteHeader(http.StatusMethodNotAllowed)
	})
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			assert.NoError(t, err)
		}
	}()

	t.Cleanup(func() {
		assert.NoError(t, srv.Shutdown(context.Background())) // t.Context() - context canceled
	})

	t.Run("запросим левую страницу", func(t *testing.T) {
		u := url.URL{
			Scheme: schemeHTTP,
			Host:   addr,
			Path:   "a",
		}
		statusCode, _, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, u, nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusNotFound, statusCode)
	})
	t.Run("положим с ошибкой", func(t *testing.T) {
		statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodPut, uDef, []byte("v= "), nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, statusCode)
		require.Empty(t, bodyBytes)
	})
	t.Run("запросим без ни чего", func(t *testing.T) {
		statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uTimeout, nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusNotFound, statusCode)
		require.Empty(t, bodyBytes)
	})
	t.Run("запросим без ни чего, но с НЕ валидным таймаутом", func(t *testing.T) {
		u := url.URL{
			Scheme:   schemeHTTP,
			Host:     addr,
			Path:     "queue",
			RawQuery: "timeout=a",
		}
		statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, u, nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, statusCode)
		require.NotEmpty(t, bodyBytes)
	})
	t.Run("запросим без ни чего, но с валидным таймаутом", func(t *testing.T) {
		statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uTimeout, nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusNotFound, statusCode)
		require.Empty(t, bodyBytes)
	})
	t.Run("положим несколько значений, запросим их несколько раз", func(t *testing.T) {
		for _, v := range reqDataSl { // пока подкинем в определенной последовательности
			statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodPut, uDef, []byte("v="+v), nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, statusCode)
			require.Empty(t, bodyBytes)
		}
		for _, v := range reqDataSl { // считаем в том же порядке
			statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uTimeout, nil, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, statusCode)
			require.EqualValues(t, v, bodyBytes)
		}

		wg := sync.WaitGroup{}
		for range len(reqDataSl) {
			wg.Add(1)
			go func() {
				defer wg.Done()

				statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uTimeout, nil, nil)
				require.NoError(t, err)
				require.Equal(t, http.StatusNotFound, statusCode)
				require.Empty(t, bodyBytes)
			}()
		}
		wg.Wait()
	})
	t.Run("запросим конкретное значение до его сущ-ия, подкинем его, ожидаем полож-ый результат", func(t *testing.T) {
		const targetVal = "abc"
		go func() {
			time.Sleep(1 * time.Second)
			statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodPut, uDef, []byte("v="+targetVal), nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, statusCode)
			require.Empty(t, bodyBytes)
		}()

		statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uDef, nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, statusCode)
		require.EqualValues(t, targetVal, bodyBytes)
	})
	t.Run("проверим на многопоточность", func(t *testing.T) {
		const amount = 10

		wg := sync.WaitGroup{}
		wg.Add(amount * 2) // put, get

		for i := range amount {
			go func() {
				defer wg.Done()
				bodyBytes := []byte("v=" + strconv.Itoa(i))
				statusCode, _, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodPut, uDef, bodyBytes, nil)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, statusCode)
			}()
		}
		for range amount {
			go func() {
				defer wg.Done()
				statusCode, _, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uTimeout, nil, nil)
				require.NoError(t, err)
				require.Contains(t, []int{http.StatusOK, http.StatusNotFound}, statusCode)
			}()
		}
		wg.Wait()

		// явно посмотрим что ни чего нет
		statusCode, bodyBytes, err := fnHTTPRequest(t.Context(), &httpClient, http.MethodGet, uTimeout, nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusNotFound, statusCode)
		require.Empty(t, bodyBytes)
	})
}
