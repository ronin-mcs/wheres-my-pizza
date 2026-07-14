package models

import (
	"time"
)

type Order struct {
	ID           int         `json:"id"`
	CustomerName string      `json:"customer_name"`
	OrderType    string      `json:"order_type"`
	Items        []OrderItem `json:"items"`

	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`

	OrderNumber     string  `json:"order_number"`
	TableNumber     *int    `json:"table_number,omitempty"`
	DeliveryAddress *string `json:"delivery_address,omitempty"`
	TotalAmount     float64 `json:"total_amount"`
	Priority        int     `json:"priority"`
	Status          string  `json:"status"`
	ProcessedBy     string  `json:"processed_by,omitempty"`
}

type OrderItem struct {
	Name     string  `json:"name"`
	Quantity int     `json:"quantity"`
	Price    float64 `json:"price"`
}

type CreateOrderRequest struct {
	CustomerName    string      `json:"customer_name"`
	OrderType       string      `json:"order_type"`
	TableNumber     *int        `json:"table_number,omitempty"`
	DeliveryAddress *string     `json:"delivery_address,omitempty"`
	Items           []OrderItem `json:"items"`
}

type CreateOrderResponse struct {
	OrderNumber string  `json:"order_number"`
	Status      string  `json:"status"`
	TotalAmount float64 `json:"total_amount"`
}

// ==================================================================================
// order payload for broker

type OrderMessage struct {
	OrderNumber     string      `json:"order_number"`
	CustomerName    string      `json:"customer_name"`
	OrderType       string      `json:"order_type"`
	TableNumber     *int        `json:"table_number"`
	DeliveryAddress *string     `json:"delivery_address"`
	Items           []OrderItem `json:"items"`
	TotalAmount     float64     `json:"total_amount"`
	Priority        int         `json:"priority"`
}

func NewOrderMessage(order *Order) *OrderMessage {
	return &OrderMessage{
		OrderNumber:     order.OrderNumber,
		CustomerName:    order.CustomerName,
		OrderType:       order.OrderType,
		TableNumber:     order.TableNumber,
		DeliveryAddress: order.DeliveryAddress,
		Items:           order.Items,
		TotalAmount:     order.TotalAmount,
		Priority:        order.Priority,
	}
}

// =================================================================================

type OutboxPayload struct {
	MessageID   string `json:"message_id"`
	PayloadJson []byte `json:"payload"`
	Priority    int    `json:"priority"`
	RoutingKey  string `json:"routing_key"`
}
