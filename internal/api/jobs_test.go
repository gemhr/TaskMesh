package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestJobReadRoutesRequireOperatorAndBoundInput(t *testing.T) {
	router := gin.New()
	token := strings.Repeat("a", 32)
	jobRoutes(router, nil, token)
	for _, c := range []struct {
		path, authorization string
		status              int
	}{
		{"/v1/jobs/1/progress", "", http.StatusUnauthorized},
		{"/v1/jobs/1/results", "Bearer other", http.StatusUnauthorized},
		{"/v1/jobs/bad", "Bearer " + token, http.StatusBadRequest},
		{"/v1/jobs/1/units?limit=bad", "Bearer " + token, http.StatusBadRequest},
		{"/v1/jobs/1/units/bad/attempts", "Bearer " + token, http.StatusBadRequest},
	} {
		req := httptest.NewRequest(http.MethodGet, c.path, nil)
		req.Header.Set("Authorization", c.authorization)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != c.status {
			t.Fatal(c.path, w.Code, c.status)
		}
	}
}
