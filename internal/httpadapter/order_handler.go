package httpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"unicode"
	"unicode/utf8"

	"wheres-my-pizza/internal/domain"
	"wheres-my-pizza/internal/logging"
	"wheres-my-pizza/internal/models"
)

type OrderHandler struct {
	logger  *logging.Logger
	service *domain.OrderService
}

func NewOrderHandler(orderService *domain.OrderService, logger *logging.Logger) *OrderHandler {
	return &OrderHandler{
		service: orderService,
		logger:  logger,
	}
}

// func (h *OrderHandler) StartOutbox(r *http.Request) {
// 	h.logger.Debug("start_outbox", "Starting outbox")

// 	err := <-h.service.StartOutbox(r.Context())
// 	if err != nil {
// 		h.logger.Error("start_outbox", "failed to start outbox", err)
// 	}
// }

func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	var request models.Order

	body, err := io.ReadAll(r.Body)
	if err != nil {
		h.logger.Error("read_request_body", "failed to read request body", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := json.Unmarshal(body, &request); err != nil {
		h.logger.Error("unmarshal_request_body", "failed to unmarshal request body", err)
		http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
		return
	}

	h.logger.Debug("order_received", "Order request body decoded")

	if err := h.validateRequestBody(&request); err != nil {
		h.logger.Error("validate_request_body", "failed to validate request body", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	h.enrichOrder(&request)

	idempotencyKey := r.Header.Get("Idempotency-Key")
	ctx := context.WithValue(r.Context(), "Idempotency-Key", idempotencyKey)

	if err := h.service.CreateOrder(ctx, &request); err != nil {
		if errors.Is(err, models.ErrHttpIdempotencyKeyConflict) {
			h.logger.Info("create_order", "orders already exists", "order_id", request.ID)
			writeCreateOrderResponse(w, request)
		}
		h.logger.Error("create_order", "failed to create order", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	h.logger.Debug("order_created", "Order created", "order_id", request.ID)
	writeCreateOrderResponse(w, request)
}

func (h *OrderHandler) validateRequestBody(request *models.Order) error {
	customerNameLength := utf8.RuneCountInString(request.CustomerName)
	if customerNameLength < 1 || customerNameLength > 100 {
		return errors.New("customer_name must be between 1 and 100 characters")
	}

	for _, char := range request.CustomerName {
		if !unicode.IsLetter(char) && char != ' ' && char != '-' && char != '\'' {
			return errors.New("customer_name must contain only letters, spaces, hyphens, and apostrophes")
		}
	}

	switch request.OrderType {
	case "dine_in":
		if request.TableNumber == nil {
			return errors.New("table_number is required for dine_in orders")
		}
		if *request.TableNumber < 1 || *request.TableNumber > 100 {
			return errors.New("table_number must be between 1 and 100")
		}
		if request.DeliveryAddress != nil {
			return errors.New("delivery_address must not be present for dine_in orders")
		}
	case "delivery":
		if request.DeliveryAddress == nil {
			return errors.New("delivery_address is required for delivery orders")
		}
		if utf8.RuneCountInString(*request.DeliveryAddress) < 10 {
			return errors.New("delivery_address must be at least 10 characters")
		}
		if request.TableNumber != nil {
			return errors.New("table_number must not be present for delivery orders")
		}
	case "takeout":
		if request.TableNumber != nil {
			return errors.New("table_number must not be present for takeout orders")
		}
		if request.DeliveryAddress != nil {
			return errors.New("delivery_address must not be present for takeout orders")
		}
	default:
		return errors.New("order_type must be one of: dine_in, takeout, delivery")
	}

	if len(request.Items) < 1 || len(request.Items) > 20 {
		return errors.New("items must contain between 1 and 20 items")
	}

	for index, item := range request.Items {
		itemNameLength := utf8.RuneCountInString(item.Name)
		if itemNameLength < 1 || itemNameLength > 50 {
			return fmt.Errorf("items[%d].name must be between 1 and 50 characters", index)
		}

		if item.Quantity < 1 || item.Quantity > 10 {
			return fmt.Errorf("items[%d].quantity must be between 1 and 10", index)
		}

		if item.Price < 0.01 || item.Price > 999.99 {
			return fmt.Errorf("items[%d].price must be between 0.01 and 999.99", index)
		}
	}

	return nil
}

func (h *OrderHandler) enrichOrder(request *models.Order) {
	var totalAmount float64
	for _, item := range request.Items {
		totalAmount += item.Price * float64(item.Quantity)
	}

	priority := 1
	if totalAmount > 100 {
		priority = 10
	} else if totalAmount >= 50 {
		priority = 5
	}

	request.Priority = priority
	request.TotalAmount = totalAmount
}

func writeCreateOrderResponse(w http.ResponseWriter, order models.Order) {
	response := models.CreateOrderResponse{
		OrderNumber: order.OrderNumber,
		Status:      order.Status,
		TotalAmount: order.TotalAmount,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(response)
}
