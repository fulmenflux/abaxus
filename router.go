package main

import (
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/server"
	"github.com/gofiber/fiber/v2"
)

func buildRouter(app *container.App) *fiber.App {
	return server.Build(app)
}
