package models

import (
	"time"
)

type OrderMessage struct {
	ID              int         `json:"id"`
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
		ID:              order.ID,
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

// ================== если понадобиться более гибкий message в Notification subscriber ======================================================

type StatusUpdateMessage struct {
	OrderNumber             string    `json:"order_number"`
	OldStatus               string    `json:"old_status"`
	NewStatus               string    `json:"new_status"`
	ChangedBy               string    `json:"changed_by"`
	Timestamp               time.Time `json:"timestamp"`
	EstimatedCompletionTime time.Time `json:"estimated_completion"`
}

// func NewStatusUpdateMessage(OrderMessage *models.OrderMessage) *StatusUpdateMessage {
// 	return &StatusUpdateMessage{
// 		OrderNumber:             OrderMessage.OrderNumber,
// 		OldStatus:               "received",
// 		NewStatus:               OrderMessage.NewStatus,
// 		ChangedBy:               OrderMessage.ChangedBy,
// 		EstimatedCompletionTime: OrderMessage.EstimatedCompletionTime,
// 	}
// }
