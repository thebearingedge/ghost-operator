/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	blogv1 "example.com/api/v1"
)

const svcNamePrefix = "ghost-service-"
const pvcNamePrefix = "ghost-data-pvc-"
const deploymentNamePrefix = "ghost-deployment-"

// GhostReconciler reconciles a Ghost object
type GhostReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=blog.example.com,resources=ghosts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=blog.example.com,resources=ghosts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blog.example.com,resources=ghosts/finalizers,verbs=update
// +kubebuilder:rbac:groups=blog.example.com,resources=ghosts/events,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="", resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Ghost object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *GhostReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	ghost := &blogv1.Ghost{}
	if err := r.Get(ctx, req.NamespacedName, ghost); err != nil {
		log.Error(err, "Failed to get Ghost")
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	var (
		isPvcReady        = false
		isDeploymentReady = false
		isServiceReady    = false
	)

	log.Info("Reconciling Ghost", "imageTag", ghost.Spec.ImageTag, "team", ghost.ObjectMeta.Namespace)

	if err := r.addPvcIfNotExists(ctx, ghost); err != nil {
		log.Error(err, "Failed to add PVC for Ghost")
		addCondition(&ghost.Status, "PVCNotReady", metav1.ConditionFalse, "PVCNotReady", "Failed to add PVC for Ghost")
		return ctrl.Result{}, err
	} else {
		isPvcReady = true
	}

	if err := r.addOrUpdateDeployment(ctx, ghost); err != nil {
		log.Error(err, "failed to add or update Deployment for Ghost")
		addCondition(&ghost.Status, "DeploymentNotReady", metav1.ConditionFalse, "DeploymentNotReady", "Failed to add or update Deployment for Ghost")
		return ctrl.Result{}, err
	} else {
		isDeploymentReady = true
	}

	if err := r.addServiceIfNotExists(ctx, ghost); err != nil {
		log.Error(err, "Failed to add Service for Ghost")
		addCondition(&ghost.Status, "ServiceNotReady", metav1.ConditionFalse, "ServiceNotReady", "Failed to add Service for Ghost")
		return ctrl.Result{}, err
	} else {
		isServiceReady = true
	}

	if isPvcReady && isDeploymentReady && isServiceReady {
		addCondition(&ghost.Status, "GhostReady", metav1.ConditionTrue, "AllSubresourcesReady", "All subresources are ready")
	}

	log.Info("Reconciliation complete")

	if err := r.updateStatus(ctx, ghost); err != nil {
		log.Error(err, "Failed to update Ghost status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *GhostReconciler) addPvcIfNotExists(ctx context.Context, ghost *blogv1.Ghost) error {
	log := logf.FromContext(ctx)

	pvc := &corev1.PersistentVolumeClaim{}
	pvcName := pvcNamePrefix + ghost.ObjectMeta.Namespace

	err := r.Get(ctx, client.ObjectKey{Namespace: ghost.ObjectMeta.Namespace, Name: pvcName}, pvc)
	if err != nil && client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("checking for pvc: %w", err)
	}
	if err == nil {
		return nil
	}

	pvc = createGhostPvc(ghost, pvcName)
	if err := controllerutil.SetControllerReference(ghost, pvc, r.Scheme); err != nil {
		return fmt.Errorf("setting controller reference: %w", err)
	}

	if err := r.Create(ctx, pvc); err != nil {
		return fmt.Errorf("creating pvc: %w", err)
	}

	r.recorder.Eventf(ghost, nil, corev1.EventTypeNormal, "PVCReady", "created pvc %s", pvcName)

	log.Info("PVC created", "pvc", pvcName)

	return nil
}

func (r *GhostReconciler) addOrUpdateDeployment(ctx context.Context, ghost *blogv1.Ghost) error {
	log := logf.FromContext(ctx)

	deploymentList := &appsv1.DeploymentList{}
	labelSelector := labels.Set{"app": "ghost-" + ghost.ObjectMeta.Namespace}

	err := r.List(ctx, deploymentList, &client.ListOptions{
		Namespace:     ghost.ObjectMeta.Namespace,
		LabelSelector: labelSelector.AsSelector(),
	})
	if err != nil {
		return fmt.Errorf("listing deployments: %w", err)
	}

	if len(deploymentList.Items) == 0 {
		deployment := createGhostDeployment(ghost)

		if err := controllerutil.SetControllerReference(ghost, deployment, r.Scheme); err != nil {
			return fmt.Errorf("setting controller reference for deployment: %w", err)
		}

		if err := r.Create(ctx, deployment); err != nil {
			return fmt.Errorf("creating deployment: %w", err)
		}

		r.recorder.Eventf(ghost, nil, corev1.EventTypeNormal, "DeploymentCreated", "created deployment", "")

		log.Info("Deployment created", "team", ghost.ObjectMeta.Namespace)

		return nil
	}

	currentDeployment := &deploymentList.Items[0]
	desiredDeployment := createGhostDeployment(ghost)

	if currentDeployment.Spec.Template.Spec.Containers[0].Image != desiredDeployment.Spec.Template.Spec.Containers[0].Image {
		currentDeployment.Spec = desiredDeployment.Spec

		if err := r.Update(ctx, currentDeployment); err != nil {
			return fmt.Errorf("updating current deployment: %w", err)
		}

		r.recorder.Eventf(ghost, nil, corev1.EventTypeNormal, "DeploymentUpdated", "updated deployment", "")

		log.Info("Deployment updated", "deployment", currentDeployment.Name)
	} else {
		log.Info("Deployment is up to date, no action required", "deployment", currentDeployment.Name)
	}

	return nil
}

func (r *GhostReconciler) addServiceIfNotExists(ctx context.Context, ghost *blogv1.Ghost) error {
	log := logf.FromContext(ctx)

	service := &corev1.Service{}
	err := r.Get(ctx, client.ObjectKey{Namespace: ghost.ObjectMeta.Namespace, Name: svcNamePrefix + ghost.ObjectMeta.Namespace}, service)
	if err != nil && client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("getting current service: %w", err)
	}
	if err == nil {
		return nil
	}

	service = createGhostService(ghost)
	if err := controllerutil.SetControllerReference(ghost, service, r.Scheme); err != nil {
		return fmt.Errorf("setting controller reference for service: %w", err)
	}

	if err := r.Create(ctx, service); err != nil {
		return fmt.Errorf("creating service: %w", err)
	}

	r.recorder.Eventf(ghost, nil, corev1.EventTypeNormal, "ServiceCreated", "created service", "")

	log.Info("Service created", "service", service.Name)

	return nil
}

func (r *GhostReconciler) updateStatus(ctx context.Context, ghost *blogv1.Ghost) error {
	if err := r.Status().Update(ctx, ghost); err != nil {
		return fmt.Errorf("updating ghost status: %w", err)
	}

	return nil
}

func createGhostPvc(ghost *blogv1.Ghost, pvcName string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: ghost.ObjectMeta.Namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}
}

func createGhostDeployment(ghost *blogv1.Ghost) *appsv1.Deployment {
	replicas := int32(1)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: deploymentNamePrefix,
			Namespace:    ghost.ObjectMeta.Namespace,
			Labels: map[string]string{
				"app": "ghost-" + ghost.ObjectMeta.Namespace,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app": "ghost-" + ghost.ObjectMeta.Namespace,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app": "ghost-" + ghost.ObjectMeta.Namespace,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "ghost",
							Image: "ghost:" + ghost.Spec.ImageTag,
							Env: []corev1.EnvVar{
								{
									Name:  "NODE_ENV",
									Value: "development",
								},
								{
									Name:  "database__connection__filename",
									Value: "/var/lib/ghost/content/data/ghost.db",
								},
							},
							Ports: []corev1.ContainerPort{
								{
									ContainerPort: 2368,
								},
							},
							VolumeMounts: []corev1.VolumeMount{
								{
									Name:      "ghost-data",
									MountPath: "/var/lib/ghost/content",
								},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "ghost-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: pvcNamePrefix + ghost.ObjectMeta.Namespace,
								},
							},
						},
					},
				},
			},
		},
	}
}

func createGhostService(ghost *blogv1.Ghost) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ghost-service-" + ghost.ObjectMeta.Namespace,
			Namespace: ghost.ObjectMeta.Namespace,
		},
		Spec: corev1.ServiceSpec{
			Type: corev1.ServiceTypeNodePort,
			Ports: []corev1.ServicePort{
				{
					Port:       80,
					TargetPort: intstr.FromInt(2368),
					NodePort:   30001,
				},
			},
			Selector: map[string]string{
				"app": "ghost-" + ghost.ObjectMeta.Namespace,
			},
		},
	}
}

func addCondition(status *blogv1.GhostStatus, conditionType string, statusType metav1.ConditionStatus, reason string, message string) {
	for i, condition := range status.Conditions {
		if condition.Type == conditionType {
			status.Conditions[i].Status = statusType
			status.Conditions[i].Reason = reason
			status.Conditions[i].Message = message
			status.Conditions[i].LastTransitionTime = metav1.Now()
			return
		}
	}

	condition := metav1.Condition{
		Type:               conditionType,
		Status:             statusType,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}

	status.Conditions = append(status.Conditions, condition)
}

// SetupWithManager sets up the controller with the Manager.
func (r *GhostReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.recorder = mgr.GetEventRecorder("ghost-controller")

	return ctrl.NewControllerManagedBy(mgr).
		For(&blogv1.Ghost{}).
		Named("ghost").
		Complete(r)
}
