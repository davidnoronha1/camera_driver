import os
from ament_index_python.packages import get_package_share_directory
from launch import LaunchDescription
from launch_ros.actions import Node


def generate_launch_description():
    pkg_share = get_package_share_directory('camera_driver')
    return LaunchDescription([
        Node(
            package='camera_driver',
            executable='camera_driver_ros2_node',
            cwd=pkg_share,
            arguments=[os.path.join(pkg_share, 'config', 'ros2_playback.yaml')],
            output='screen',
        ),
    ])
