package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/golang-jwt/jwt/v5"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

type Config struct {
	ClickHouse struct {
		Addr     string `json:"addr"`
		Username string `json:"username"`
		Password string `json:"password"`
		Database string `json:"database"`
	} `json:"clickhouse"`
	Server struct {
		Port string `json:"port"`
	} `json:"server"`
	JWTSecret string `json:"jwt_secret"`
}

type User struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

type ReportData struct {
	UserID           uint32  `json:"user_id"`
	DeviceID         string  `json:"device_id"`
	UsageInMinutes   uint32  `json:"usage_in_munutes"`
	AvgBatteryLevel  float32 `json:"avg_battery_level"`
	MaxSignalQuality uint8   `json:"max_signal_quality"`
	ActivityCount    uint32  `json:"activity_count"`
	IntensityScore   float32 `json:"intensity_score"`
	ComfortScore     float32 `json:"comfort_score"`
	PerformanceScore float32 `json:"performance_score"`
}

// Claims represents the JWT claims
type Claims struct {
	UserID string `json:"user_id"`
	Name   string `json:"name"`
	Email  string `json:"email"`
	jwt.RegisteredClaims
}

type App struct {
	echo       *echo.Echo
	clickhouse driver.Conn
	config     Config
	jwtSecret  []byte
}

func NewApp() *App {
	app := &App{}
	app.loadConfig()
	app.initClickHouse()
	app.initEcho()
	app.setupRoutes()
	return app
}

func (a *App) loadConfig() {
	// Set default configuration
	a.config.ClickHouse.Addr = getEnv("CLICKHOUSE_ADDR", "clickhouse:9000")
	a.config.ClickHouse.Username = getEnv("CLICKHOUSE_USER", "default")
	a.config.ClickHouse.Password = getEnv("CLICKHOUSE_PASSWORD", "")
	a.config.ClickHouse.Database = getEnv("CLICKHOUSE_DB", "prosthetic_reporting")
	a.config.Server.Port = getEnv("SERVER_PORT", "8080")
	a.config.JWTSecret = getEnv("JWT_SECRET", "default_secret_for_development_purposes_only")

	a.jwtSecret = []byte(a.config.JWTSecret)

	log.Printf("Configuration loaded: %+v", a.config)
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func (a *App) initClickHouse() {
	var err error
	ctx := context.Background()

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{a.config.ClickHouse.Addr},
		Auth: clickhouse.Auth{
			Database: a.config.ClickHouse.Database,
			Username: a.config.ClickHouse.Username,
			Password: a.config.ClickHouse.Password,
		},
		Debugf: func(format string, v ...interface{}) {
			log.Printf("[ClickHouse] %s", fmt.Sprintf(format, v...))
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
		},
		DialTimeout: 10 * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to connect to ClickHouse: %v", err)
	}

	a.clickhouse = conn

	if err := a.clickhouse.Ping(ctx); err != nil {
		log.Fatalf("Failed to ping ClickHouse: %v", err)
	}

	log.Println("Connected to ClickHouse successfully")
}

func (a *App) initEcho() {
	e := echo.New()

	// Middleware
	e.Use(middleware.Logger())
	e.Use(middleware.Recover())
	e.Use(middleware.CORS())

	e.GET("/health", func(c echo.Context) error {
		return c.JSON(http.StatusOK, map[string]string{
			"status":    "ok",
			"timestamp": time.Now().UTC().Format(time.RFC3339),
		})
	})

	a.echo = e
}

func (a *App) setupRoutes() {
	// Public routes
	a.echo.GET("/health", a.healthCheck)

	// Protected routes group
	g := a.echo.Group("/api")
	g.Use(a.authMiddleware)
	g.GET("/reports", a.getReports)
}

func (a *App) healthCheck(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{
		"status":    "ok",
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	})
}

// authMiddleware validates the JWT token
func (a *App) authMiddleware(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		authHeader := c.Request().Header.Get("Authorization")
		if authHeader == "" {
			return echo.NewHTTPError(http.StatusUnauthorized, "Authorization header required")
		}

		tokenString := strings.TrimPrefix(authHeader, "Bearer ")
		if tokenString == authHeader {
			return echo.NewHTTPError(http.StatusUnauthorized, "Bearer token required")
		}

		claims := &Claims{}
		jwt.ParseWithClaims(tokenString, claims, func(token *jwt.Token) (interface{}, error) {
			return a.jwtSecret, nil
		})

		parsedUserID, err := strconv.Atoi(claims.UserID)
		if err != nil {
			return echo.NewHTTPError(http.StatusUnauthorized, "Invalid user_id")
		}

		// Store the user in the request context
		user := &User{
			ID:    parsedUserID,
			Name:  claims.Name,
			Email: claims.Email,
		}
		c.Set("user", user)

		return next(c)
	}
}

func (a *App) getReports(c echo.Context) error {
	user, ok := c.Get("user").(*User)
	if !ok {
		return echo.NewHTTPError(http.StatusInternalServerError, "User not found in context")
	}

	reportDateRaw := c.QueryParam("reportDate")
	if reportDateRaw == "" {
		return echo.NewHTTPError(http.StatusBadRequest, "Not provided date")
	}

	reportDate, err := time.Parse("02/01/06", reportDateRaw)
	if err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, "Not valid report date")
	}

	ctx := context.Background()

	query := `
		SELECT
			f.customer_id,
			f.device_id,
			f.usage_minutes,
			f.avg_battery_level,
			f.max_signal_quality,
			f.activity_count,
			f.usage_intensity_score,
			f.comfort_score,
			f.performance_score
		FROM fact_prosthetic_usage f
		WHERE f.customer_id = (select customer_id from dim_customers where customer_id = ? limit 1) and f.date_id in (select date_id from dim_date where date = ?)
		LIMIT 100
	`

	rows, err := a.clickhouse.Query(ctx, query, user.ID, reportDate.Format("2006-01-02"))
	if err != nil {
		log.Printf("Error querying reports: %v", err)
		return echo.NewHTTPError(http.StatusInternalServerError, "Failed to retrieve reports")
	}
	defer rows.Close()

	var reports []ReportData
	for rows.Next() {
		var report ReportData

		if err := rows.Scan(
			&report.UserID,
			&report.DeviceID,
			&report.UsageInMinutes,
			&report.AvgBatteryLevel,
			&report.MaxSignalQuality,
			&report.ActivityCount,
			&report.IntensityScore,
			&report.ComfortScore,
			&report.PerformanceScore,
		); err != nil {
			log.Printf("Error scanning row: %v", err)
			continue
		}

		reports = append(reports, report)
	}

	if err = rows.Err(); err != nil {
		log.Printf("Row iteration error: %v", err)
		return echo.NewHTTPError(http.StatusInternalServerError, "Failed to retrieve reports")
	}

	return c.JSON(http.StatusOK, map[string]interface{}{
		"reports": reports,
	})
}

func (a *App) Run() {
	port := fmt.Sprintf(":%s", a.config.Server.Port)
	log.Printf("Starting server on port %s", port)

	log.Fatal(a.echo.Start(port))
}

func main() {
	app := NewApp()
	app.Run()
}
