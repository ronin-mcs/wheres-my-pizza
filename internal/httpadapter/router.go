package httpadapter

import (
	"net/http"
	"strings"

	"wheres-my-pizza/internal/domain"
	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"
)

func NewOrderRouter(orderService *domain.OrderService, logger *logging.Logger, maxConcurrent int) http.Handler {
	semaphore := models.NewSemaphore(maxConcurrent)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := normalizedPath(r)
		requestLogger := requestLogger(w, r, logger)
		handler := NewOrderHandler(orderService, requestLogger)

		switch {
		case path == "/orders":
			if r.Method != http.MethodPost {
				methodNotAllowed(w, http.MethodPost)
				return
			}

			if !semaphore.TryAcquire() {
				http.Error(w, "too many concurrent orders", http.StatusServiceUnavailable)
				return
			}
			defer semaphore.Release()

			handler.CreateOrder(w, r)
		default:
			http.NotFound(w, r)
		}
	})
}

func NewTrackingRouter() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := normalizedPath(r)

		switch {
		case isOrderRoute(path, "status"):
			if r.Method != http.MethodGet {
				methodNotAllowed(w, http.MethodGet)
				return
			}

			notImplemented(w)

		case isOrderRoute(path, "history"):
			if r.Method != http.MethodGet {
				methodNotAllowed(w, http.MethodGet)
				return
			}

			notImplemented(w)

		case path == "/workers/status":
			if r.Method != http.MethodGet {
				methodNotAllowed(w, http.MethodGet)
				return
			}

			notImplemented(w)

		default:
			http.NotFound(w, r)
		}
	})
}

func normalizedPath(r *http.Request) string {
	path := r.URL.Path
	if path != "/" {
		path = strings.TrimRight(path, "/")
		r.URL.Path = path
	}

	return path
}

func isOrderRoute(path, action string) bool {
	parts := strings.Split(path, "/")

	return len(parts) == 4 && parts[1] == "orders" && parts[2] != "" && parts[3] == action
}

func methodNotAllowed(w http.ResponseWriter, allowedMethods ...string) {
	w.Header().Set("Allow", strings.Join(allowedMethods, ", "))
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
}

func notImplemented(w http.ResponseWriter) {
	http.Error(w, "not implemented", http.StatusNotImplemented)
}

func requestLogger(w http.ResponseWriter, r *http.Request, logger *logging.Logger) *logging.Logger {
	requestID := r.Header.Get("X-Request-ID")
	if requestID == "" {
		requestID = logging.NewRequestID()
	}

	w.Header().Set("X-Request-ID", requestID)

	return logger.WithRequestID(requestID)
}
