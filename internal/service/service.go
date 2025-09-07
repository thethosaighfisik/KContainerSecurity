package service 

import (
	"KasperskyContainerSecurity/internal/repository"
	"KasperskyContainerSecurity/pkg/logger"


)

type Service interface {
	AddTaskToQueue(ID, Payload string, MaxRetries int)
	StartWorkers(workers int)
	GracefulShutdown()
}

type ServiceLayer struct{
	repository *repository.RepositoryLayer
	log *logger.SlogLogger
}

func NewServiceLayer(repository *repository.RepositoryLayer, log *logger.SlogLogger) *ServiceLayer{
	return &ServiceLayer{repository:repository, log:log}
}

func (s *ServiceLayer) AddTaskToQueue(ID, Payload string, MaxRetries int){
	task := repository.Task{ID: ID, Payload:Payload, MaxRetries:MaxRetries, State:"queued"}

	err := s.repository.AddTaskToQueue(task)
	if err != nil{
		s.log.Error("add task failed", err)
	}
}

func (s *ServiceLayer) StartWorkers(workers int){
	s.repository.StartWorkers(workers)
}

func (s *ServiceLayer) GracefulShutdown(){
	s.repository.GracefulShutdown()
}








