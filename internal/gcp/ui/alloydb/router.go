package alloydbui

import (
	"github.com/go-chi/chi/v5"

	"jaiscloud/internal/config"
)

// BuildRouter returns the chi router for the AlloyDB UI API.
func BuildRouter(p ProviderInterface, cfg *config.Config) chi.Router {
	h := NewHandler(p, cfg)
	r := chi.NewRouter()

	r.Get("/clusters", h.ListClusters)
	r.Post("/clusters", h.CreateCluster)
	r.Get("/clusters/{location}/{cluster}", h.GetCluster)
	r.Patch("/clusters/{location}/{cluster}", h.UpdateCluster)
	r.Delete("/clusters/{location}/{cluster}", h.DeleteCluster)

	r.Get("/clusters/{location}/{cluster}/instances", h.ListInstances)
	r.Post("/clusters/{location}/{cluster}/instances", h.CreateInstance)
	r.Get("/clusters/{location}/{cluster}/instances/{instance}", h.GetInstance)
	r.Patch("/clusters/{location}/{cluster}/instances/{instance}", h.UpdateInstance)
	r.Delete("/clusters/{location}/{cluster}/instances/{instance}", h.DeleteInstance)

	r.Get("/clusters/{location}/{cluster}/users", h.ListUsers)
	r.Post("/clusters/{location}/{cluster}/users", h.CreateUser)
	r.Patch("/clusters/{location}/{cluster}/users/{user}", h.UpdateUser)
	r.Delete("/clusters/{location}/{cluster}/users/{user}", h.DeleteUser)

	r.Get("/operations", h.ListOperations)
	r.Get("/locations", h.ListLocations)
	r.Get("/dataplane", h.GetDataPlane)

	return r
}
