package main

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"os"
	"strings"
)

func loadAPIToken() (string, error) {
	token := os.Getenv("NEXUS_API_TOKEN")

	if len([]byte(token)) < 32 {
		return "", errors.New(
			"NEXUS_API_TOKEN must contain at least 32 bytes",
		)
	}

	if strings.TrimSpace(token) != token {
		return "", errors.New(
			"NEXUS_API_TOKEN must not have leading or trailing whitespace",
		)
	}

	return token, nil
}

func bearerAuth(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "

		header := r.Header.Get("Authorization")

		if !strings.HasPrefix(header, prefix) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		provided := strings.TrimPrefix(header, prefix)

		if len(provided) != len(token) ||
			subtle.ConstantTimeCompare([]byte(provided), []byte(token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func configuredAddress() string {
	address := os.Getenv("NEXUS_ADDR")
	if address == "" {
		return ":8080"
	}
	return address
}
