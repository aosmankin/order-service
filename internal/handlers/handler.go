package handlers

import (
	"database/sql"
	"encoding/json"
	"html/template"
	"log"
	"net/http"

	"order-service/internal/cache"
	"order-service/internal/database"
	"order-service/internal/model"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type Handler struct {
	DB    *sql.DB
	Cache *cache.InMemoryCache
	Tmpl  *template.Template
}

// getOrder пытается получить заказ из кэша, при промахе — из БД (и кладёт в кэш).
func (h *Handler) getOrder(orderUID string) (*model.Order, error) {
	if order, ok := h.Cache.Get(orderUID); ok {
		return order, nil
	}
	order, err := database.GetOrder(h.DB, orderUID)
	if err != nil {
		return nil, err
	}
	h.Cache.Set(orderUID, order)
	return order, nil
}

// GetOrderJSON - отображение заказа в JSON виде
func (h *Handler) GetOrderJSON(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not GET", http.StatusMethodNotAllowed)
		return
	}
	orderUID := r.PathValue("order_uid")
	if orderUID == "" {
		http.Error(w, "order_uid is required", http.StatusBadRequest)
		return
	}

	order, err := h.getOrder(orderUID)
	if err != nil {
		log.Println("order not found:", err)
		http.Error(w, "Order not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(order); err != nil {
		http.Error(w, "Error encoding JSON", http.StatusInternalServerError)
	}
}

// GetOrders — HTML-отображение заказа: GET /order/{order_uid}
func (h *Handler) GetOrders(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not GET", http.StatusMethodNotAllowed)
		return
	}
	orderUID := r.PathValue("order_uid")
	if orderUID == "" {
		http.Error(w, "order_uid is required", http.StatusBadRequest)
		return
	}

	order, err := h.getOrder(orderUID)
	if err != nil {
		log.Println("order not found:", err)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		data := struct{ OrderUID string }{OrderUID: orderUID}
		if err := h.Tmpl.ExecuteTemplate(w, "not_found.html", data); err != nil {
			http.Error(w, "Error rendering not found page", http.StatusInternalServerError)
		}
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := h.Tmpl.ExecuteTemplate(w, "order.html", order); err != nil {
		http.Error(w, "Error of executing template", http.StatusInternalServerError)
	}
}

func (h *Handler) HomePage(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "web/static/index.html")
}
