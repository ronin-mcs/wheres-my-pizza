package amqpadapter

import "wheres-my-pizza/internal/models"

type OrderMessage struct {
	OrderNumber     string             `json:"order_number"`
	CustomerName    string             `json:"customer_name"`
	OrderType       string             `json:"order_type"`
	TableNumber     *int               `json:"table_number"`
	DeliveryAddress *string            `json:"delivery_address"`
	Items           []models.OrderItem `json:"items"`
	TotalAmount     float64            `json:"total_amount"`
	Priority        int                `json:"priority"`
}

func NewOrderMessage(order *models.Order) *OrderMessage {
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
