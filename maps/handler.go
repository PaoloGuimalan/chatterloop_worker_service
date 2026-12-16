package maps

import (
	"net/http"
	"worker_service/maps/endpoints"
)

func MapsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", endpoints.BaseHandler)
	return mux
}