package endpoints

import (
	"encoding/json"
	"net/http"
)

func BaseHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	response := map[string]string{"message": "You are accessing maps endpoint dir"}
	json.NewEncoder(w).Encode(response)
}