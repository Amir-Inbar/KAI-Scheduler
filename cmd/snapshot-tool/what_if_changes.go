// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/plugins/snapshot"
	enginev2 "github.com/kai-scheduler/api/scheduling/v2"
)

type namedObject interface {
	comparable
	metav1.Object
}

func applyChanges(snap *snapshot.Snapshot, filename string) ([]string, error) {
	objects, err := readObjects(filename)
	if err != nil {
		return nil, err
	}
	shardSelector, err := snap.SchedulerParams.PartitionParams.GetLabelSelector()
	if err != nil {
		return nil, err
	}

	descriptions := make([]string, 0, len(objects))
	for _, object := range objects {
		if err := validateMetadata(object, shardSelector); err != nil {
			return nil, err
		}
		description, err := applyObject(snap.RawObjects, object)
		if err != nil {
			return nil, err
		}
		descriptions = append(descriptions, description)
	}
	if err := validateParentQueues(objects, snap.RawObjects.Queues); err != nil {
		return nil, err
	}
	return descriptions, nil
}

func validateMetadata(object runtime.Object, shardSelector labels.Selector) error {
	metadata, ok := object.(metav1.Object)
	if !ok || metadata.GetName() == "" {
		return fmt.Errorf("%T has no name", object)
	}
	if !shardSelector.Matches(labels.Set(metadata.GetLabels())) {
		return fmt.Errorf("the labels of %s do not match the scheduling shard of the snapshot (%s)",
			metadata.GetName(), shardSelector)
	}
	return nil
}

func validateParentQueues(objects []runtime.Object, queues []*enginev2.Queue) error {
	for _, object := range objects {
		queue, ok := object.(*enginev2.Queue)
		if !ok || queue.Spec.ParentQueue == "" {
			continue
		}
		isParent := func(other *enginev2.Queue) bool { return other.Name == queue.Spec.ParentQueue }
		if !slices.ContainsFunc(queues, isParent) {
			return fmt.Errorf("the parent of queue %s, %s, does not exist", queue.Name, queue.Spec.ParentQueue)
		}
	}
	return nil
}

func applyObject(rawObjects *snapshot.RawKubernetesObjects, object runtime.Object) (string, error) {
	switch object := object.(type) {
	case *enginev2.Queue:
		return applyQueue(rawObjects, object)
	case *corev1.Node:
		return applyNode(rawObjects, object)
	default:
		return "", fmt.Errorf("%T is not supported, only Queue and Node are", object)
	}
}

func applyQueue(rawObjects *snapshot.RawKubernetesObjects, queue *enginev2.Queue) (string, error) {
	if queue.Spec.Resources == nil {
		return "", fmt.Errorf("queue %s has no spec.resources", queue.Name)
	}
	var replaced *enginev2.Queue
	rawObjects.Queues, replaced = replaceOrAdd(rawObjects.Queues, queue)
	return describeChange("Queue", queue.Name, replaced != nil), nil
}

func applyNode(rawObjects *snapshot.RawKubernetesObjects, node *corev1.Node) (string, error) {
	var replaced *corev1.Node
	rawObjects.Nodes, replaced = replaceOrAdd(rawObjects.Nodes, node)
	if len(node.Status.Allocatable) == 0 {
		if replaced == nil {
			return "", fmt.Errorf("node %s is new, so it needs status.allocatable", node.Name)
		}
		node.Status = replaced.Status
	}
	return describeChange("Node", node.Name, replaced != nil), nil
}

func replaceOrAdd[T namedObject](objects []T, object T) ([]T, T) {
	var replaced T
	index := slices.IndexFunc(objects, func(other T) bool { return other.GetName() == object.GetName() })
	if index < 0 {
		return append(objects, object), replaced
	}
	replaced = objects[index]
	object.SetUID(replaced.GetUID())
	object.SetCreationTimestamp(replaced.GetCreationTimestamp())
	objects[index] = object
	return objects, replaced
}

func describeChange(kind, name string, replaced bool) string {
	if replaced {
		return fmt.Sprintf("%s %s replaced", kind, name)
	}
	return fmt.Sprintf("%s %s added", kind, name)
}

func readObjects(filename string) ([]runtime.Object, error) {
	scheme := runtime.NewScheme()
	if err := errors.Join(corev1.AddToScheme(scheme), enginev2.AddToScheme(scheme)); err != nil {
		return nil, err
	}
	strictDecoder := serializer.NewCodecFactory(scheme, serializer.EnableStrict).UniversalDeserializer()

	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var objects []runtime.Object
	reader := utilyaml.NewYAMLReader(bufio.NewReader(file))
	for {
		document, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		decoded, err := decodeDocument(strictDecoder, document)
		if err != nil {
			return nil, err
		}
		objects = append(objects, decoded...)
	}
	if len(objects) == 0 {
		return nil, errors.New("the file has no objects")
	}
	return objects, nil
}

func decodeDocument(decoder runtime.Decoder, document []byte) ([]runtime.Object, error) {
	asJSON, err := yaml.YAMLToJSONStrict(document)
	if err != nil {
		return nil, err
	}
	isEmptyDocument := string(asJSON) == "null"
	if isEmptyDocument {
		return nil, nil
	}
	object, _, err := decoder.Decode(asJSON, nil, nil)
	if err != nil {
		return nil, err
	}
	kubectlList, isList := object.(*corev1.List)
	if !isList {
		return []runtime.Object{object}, nil
	}
	var objects []runtime.Object
	for _, item := range kubectlList.Items {
		decoded, err := decodeDocument(decoder, item.Raw)
		if err != nil {
			return nil, err
		}
		objects = append(objects, decoded...)
	}
	return objects, nil
}
