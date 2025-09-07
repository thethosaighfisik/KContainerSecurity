package main

import (
	"net/http"
	"github.com/go-chi/chi/v5"
	"os"
	"os/signal"
	"syscall"
	"context"
	"time"
	
	"KasperskyContainerSecurity/internal/handler"
	"KasperskyContainerSecurity/internal/repository"
	"KasperskyContainerSecurity/internal/service"
	"KasperskyContainerSecurity/pkg/logger"

)

func main(){
	log := logger.NewSlogLogger("prod")
	router := chi.NewRouter()
	err := os.Setenv("QUEUE_SIZE", "64")//не подключал сторонние библиотеки для подгруза переменных окружения из файла и установил прям в майн
	if err != nil{
		log.Error("set queue size failed", err)
		return
	}
	err = os.Setenv("WORKERS", "4")
	if err != nil{
		log.Error("set num workers failed", err)
		return
	}


	repository := repository.NewRepositoryLayer(log)
	service := service.NewServiceLayer(repository, log)
	handler := handler.NewHandlerLayer(service, log)

	service.StartWorkers(4)
	log.Info("workers are running")


	router.Post("/enqueue", handler.AddTaskToQueue)
	router.Get("/healthz", handler.HealthCheck)

	log.Info("server started on 8081 port")

	server := &http.Server{
        Addr:    ":8081",
        Handler: router, 
    }
	go func(){
		if err := http.ListenAndServe(":8081", router); err != nil {
			log.Error("Server failed to start: %v\n", err)
		}
	}()

	GracefulShutdown(server, service, log)

}

func GracefulShutdown(server *http.Server, service *service.ServiceLayer, log *logger.SlogLogger){
	stopSignal := make(chan os.Signal, 1)
    signal.Notify(stopSignal, syscall.SIGINT, syscall.SIGTERM)
    <-stopSignal 
	log.Info("stop signal received")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

	err := server.Shutdown(ctx)
	if err != nil{
		log.Error("error stop server")
	}

	service.GracefulShutdown()
}
