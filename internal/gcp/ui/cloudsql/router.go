package cloudsqlui

import (
	"github.com/go-chi/chi/v5"

	"jaiscloud/internal/config"
)

// BuildRouter returns the chi router for the Cloud SQL UI API.
func BuildRouter(p ProviderInterface, cfg *config.Config) chi.Router {
	h := NewHandler(p, cfg)
	r := chi.NewRouter()

	r.Get("/instances", h.ListInstances)
	r.Post("/instances", h.CreateInstance)
	r.Get("/instances/{instance}", h.GetInstance)
	r.Patch("/instances/{instance}", h.PatchInstance)
	r.Delete("/instances/{instance}", h.DeleteInstance)
	r.Post("/instances/{instance}/restart", h.RestartInstance)

	r.Get("/instances/{instance}/databases", h.ListDatabases)
	r.Post("/instances/{instance}/databases", h.CreateDatabase)
	r.Patch("/instances/{instance}/databases/{database}", h.UpdateDatabase)
	r.Delete("/instances/{instance}/databases/{database}", h.DeleteDatabase)

	r.Get("/instances/{instance}/users", h.ListUsers)
	r.Post("/instances/{instance}/users", h.CreateUser)
	r.Put("/instances/{instance}/users/{user}", h.UpdateUser)
	r.Delete("/instances/{instance}/users/{user}", h.DeleteUser)

	r.Get("/instances/{instance}/sslCerts", h.ListSslCerts)
	r.Post("/instances/{instance}/sslCerts", h.CreateSslCert)
	r.Delete("/instances/{instance}/sslCerts/{fingerprint}", h.DeleteSslCert)

	r.Get("/operations", h.ListOperations)
	r.Get("/tiers", h.ListTiers)

	return r
}
