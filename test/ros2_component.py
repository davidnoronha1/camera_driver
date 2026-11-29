"""Load two pipelines, exchange frames, and unload independently in a ROS container."""
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from ament_index_python.packages import get_package_prefix
from composition_interfaces.srv import LoadNode, UnloadNode
import rclpy
from rclpy.parameter import Parameter
from rclpy.qos import qos_profile_sensor_data
from sensor_msgs.msg import Image


def call(node, client, request):
    future = client.call_async(request)
    rclpy.spin_until_future_complete(node, future, timeout_sec=10)
    assert future.done(), client.srv_name
    return future.result()


def check_frame(node, pub, receivers, value):
    for images in receivers:
        images.clear()
    msg = Image(width=3, height=2, encoding='bgr8', step=10,
                data=[value, 7, 9, 71, 4, 6, 1, 2, 3, 0] * 2)
    expected = bytes([9, 7, value, 6, 4, 71, 3, 2, 1] * 2)
    def matches(im):
        if im.encoding != 'rgb8' or im.width != 3 or im.height != 2 or im.step < 9:
            return False
        return bytes(im.data[:9]) + bytes(im.data[im.step:im.step + 9]) == expected

    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        pub.publish(msg)
        rclpy.spin_once(node, timeout_sec=0.1)
        if all(any(matches(im) for im in images) for images in receivers):
            return
    raise AssertionError(f'Missing converted frame from {pub.topic_name}')


def run(directory):
    path = directory / 'relay.yaml'
    path.write_text('''elements:
  - {type: ROS2Source, topic: input}
  - {type: AutoVideoConverterElement, target: RGB}
  - type: MuxElement
    branches:
      - [{type: ROS2Publisher, topic: output}]
''')
    name = f'camera_component_test_{os.getpid()}'
    executable = Path(get_package_prefix('rclcpp_components')) / 'lib/rclcpp_components/component_container_mt'
    container = subprocess.Popen([executable, '--ros-args', '-r', f'__node:={name}'])
    try:
        node = rclpy.create_node(name + '_client')
        service = f'/{name}/_container'
        load = node.create_client(LoadNode, service + '/load_node')
        unload = node.create_client(UnloadNode, service + '/unload_node')
        assert load.wait_for_service(timeout_sec=10), service
        streams = []
        for ns in ('first', 'second'):
            request = LoadNode.Request(package_name='camera_driver', plugin_name='camera_driver::PipelineComponent',
                                       node_namespace=f'/{name}/{ns}')
            request.extra_arguments = [Parameter('use_intra_process_comms', value=True).to_parameter_msg()]
            if not streams:
                failure = call(node, load, request)
                assert not failure.success and 'pipeline_file' in failure.error_message, failure
            input_topic = request.node_namespace + '/input'
            if streams:
                input_topic = f'/{name}/first/output/image'
                request.remap_rules = ['input:=' + input_topic]
            request.parameters = [Parameter('pipeline_file', value=str(path)).to_parameter_msg()]
            result = call(node, load, request)
            assert result.success, result.error_message
            images = []
            topic = request.node_namespace
            pub = node.create_publisher(Image, input_topic, qos_profile_sensor_data)
            node.create_subscription(Image, topic + '/output/image', images.append, qos_profile_sensor_data)
            streams.append((result.unique_id, pub, images))
        # One submission passes between two C++ components in the same container.
        check_frame(node, streams[0][1], [streams[0][2], streams[1][2]], 13)
        for index, (uid, _, _) in enumerate(streams):
            response = call(node, unload, UnloadNode.Request(unique_id=uid))
            assert response.success, response.error_message
            if index == 0:
                check_frame(node, streams[1][1], [streams[1][2]], 33)
    finally:
        container.send_signal(signal.SIGINT)
        container.wait(timeout=10)


if __name__ == '__main__':
    rclpy.init()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            run(Path(tmp))
    finally:
        rclpy.shutdown()
