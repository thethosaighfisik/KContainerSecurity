package handler

import (
	"encoding/json"
	"net/http"


	"KasperskyContainerSecurity/internal/service"
	"KasperskyContainerSecurity/pkg/dto"
	"KasperskyContainerSecurity/pkg/logger"


)

type HandlerLayer struct{
	service *service.ServiceLayer
	log *logger.SlogLogger
}

func NewHandlerLayer(service *service.ServiceLayer, log *logger.SlogLogger) *HandlerLayer{
	return &HandlerLayer{service:service, log:log}
}

func (h *HandlerLayer) AddTaskToQueue(w http.ResponseWriter, r *http.Request){
	var Task dto.Task

	err := json.NewDecoder(r.Body).Decode(&Task)
	if err != nil{
		h.log.Error("decode task failed", err)
	}

	h.service.AddTaskToQueue(Task.ID, Task.Payload, Task.MaxRetries)
}

func (h *HandlerLayer) HealthCheck(w http.ResponseWriter, r *http.Request){
	w.WriteHeader(http.StatusOK)
    w.Write([]byte("200 OK"))
}