package main

import (
	"os"

	"wheres-my-pizza/internal/dbadapter"

	"gopkg.in/yaml.v3"
)

type appConfig struct {
	Database dbadapter.PostgresConfig `yaml:"database"`
	RabbitMQ rabbitMQConfig           `yaml:"rabbitmq"`
}

type rabbitMQConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
}

func loadConfig(path string) (appConfig, error) {
	cfg := defaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}

	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}

	return cfg, nil
}

func defaultConfig() appConfig {
	return appConfig{
		Database: dbadapter.PostgresConfig{
			Host:     "localhost",
			Port:     5432,
			User:     "restaurant_user",
			Password: "restaurant_pass",
			Database: "restaurant_db",
		},
		RabbitMQ: rabbitMQConfig{
			Host:     "localhost",
			Port:     5672,
			User:     "guest",
			Password: "guest",
		},
	}
}
