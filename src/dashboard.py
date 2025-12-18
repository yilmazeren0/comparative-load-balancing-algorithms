"""
Real-time Analytics Dashboard - Streamlit application for visualizing load balancing metrics.
Provides interactive controls for live demo parameter adjustments.
"""

import os
import time
import json
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
import redis
from collections import defaultdict

# Configuration
REDIS_HOST = os.environ.get('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.environ.get('REDIS_PORT', 6379))
REFRESH_RATE = 1  # seconds

# Page configuration
st.set_page_config(
    page_title="Load Balancer Analytics Dashboard",
    page_icon="⚖️",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .metric-card {
        background-color: #9ee8dc;
        border-radius: 10px;
        padding: 20px;
        margin: 10px 0;
    }
    .stMetric {
        background-color: #9ee8dc;
        padding: 15px;
        border-radius: 10px;
    }
    .big-font {
        font-size: 24px !important;
        font-weight: bold;
    }
    .algorithm-header {
        font-size: 28px;
        font-weight: bold;
        color: #00d4aa;
        text-align: center;
        padding: 20px;
    }
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def get_redis_connection():
    """Get Redis connection with caching."""
    try:
        client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        client.ping()
        return client
    except Exception as e:
        st.error(f"Cannot connect to Redis: {e}")
        return None


def get_load_balancer_metrics(redis_client) -> dict:
    """Fetch load balancer metrics from Redis."""
    try:
        metrics = redis_client.hgetall('load_balancer:metrics')
        if metrics:
            return {
                'algorithm': metrics.get('algorithm', 'unknown'),
                'total_requests': int(float(metrics.get('total_requests', 0))),
                'successful_requests': int(float(metrics.get('successful_requests', 0))),
                'failed_requests': int(float(metrics.get('failed_requests', 0))),
                'avg_response_time': float(metrics.get('avg_response_time', 0)),
                'throughput': float(metrics.get('throughput', 0)),
                'timestamp': metrics.get('timestamp', '')
            }
    except Exception as e:
        st.error(f"Error fetching metrics: {e}")
    
    return {
        'algorithm': 'unknown',
        'total_requests': 0,
        'successful_requests': 0,
        'failed_requests': 0,
        'avg_response_time': 0,
        'throughput': 0,
        'timestamp': ''
    }


def get_worker_stats(redis_client) -> list:
    """Fetch worker statistics from Redis."""
    workers = []
    try:
        for i in range(1, 5):
            worker_id = f"worker-{i}"
            stats = redis_client.hgetall(f'worker_stats:{worker_id}')
            if stats:
                workers.append({
                    'id': stats.get('id', worker_id),
                    'healthy': stats.get('healthy', 'False') == 'True',
                    'active_connections': int(float(stats.get('active_connections', 0))),
                    'total_requests': int(float(stats.get('total_requests', 0))),
                    'total_errors': int(float(stats.get('total_errors', 0))),
                    'avg_response_time': float(stats.get('avg_response_time', 0)),
                    'weight': int(float(stats.get('weight', 1)))
                })
    except Exception as e:
        st.error(f"Error fetching worker stats: {e}")
    
    return workers


def get_generator_metrics(redis_client) -> dict:
    """Fetch generator metrics from Redis."""
    try:
        metrics = redis_client.hgetall('generator:metrics')
        if metrics:
            return {
                'messages_sent': int(float(metrics.get('messages_sent', 0))),
                'errors': int(float(metrics.get('errors', 0))),
                'current_pattern': metrics.get('current_pattern', 'unknown'),
                'current_rate': int(float(metrics.get('current_rate', 0))),
                'rate_multiplier': float(metrics.get('rate_multiplier', 1.0))
            }
    except:
        pass
    
    return {
        'messages_sent': 0,
        'errors': 0,
        'current_pattern': 'unknown',
        'current_rate': 0,
        'rate_multiplier': 1.0
    }


def get_algorithm_comparison(redis_client) -> dict:
    """Fetch metrics for all algorithms for comparison."""
    algorithms = ['round_robin', 'weighted_round_robin', 'least_connections', 'least_response_time', 'random']
    comparison = {}
    
    try:
        for algo in algorithms:
            metrics = redis_client.hgetall(f'algorithm_metrics:{algo}')
            if metrics:
                total = int(float(metrics.get('total_requests', 0)))
                successful = int(float(metrics.get('successful_requests', 0)))
                failed = int(float(metrics.get('failed_requests', 0)))
                response_time = float(metrics.get('total_response_time', 0))
                
                comparison[algo] = {
                    'total_requests': total,
                    'successful_requests': successful,
                    'failed_requests': failed,
                    'avg_response_time': response_time / total if total > 0 else 0
                }
    except Exception as e:
        st.error(f"Error fetching algorithm comparison: {e}")
    
    return comparison


def get_request_metrics_history(redis_client, limit: int = 100) -> list:
    """Fetch recent request metrics for time series."""
    try:
        metrics = redis_client.lrange('lb_request_metrics', 0, limit)
        return [json.loads(m) for m in metrics]
    except:
        return []


def render_header():
    """Render dashboard header."""
    st.title("⚖️ Load Balancer Analytics Dashboard")
    st.markdown("**Comparative Analysis of Load Balancing Algorithms in Cloud Environments**")
    st.markdown("---")


def render_sidebar(redis_client):
    """Render sidebar with controls."""
    st.sidebar.title("🎛️ Control Panel")
    
    # Algorithm selection
    st.sidebar.subheader("Algorithm Selection")
    algorithms = ['round_robin', 'weighted_round_robin', 'least_connections', 'least_response_time', 'random']
    algo_names = {
        'round_robin': 'Round Robin',
        'weighted_round_robin': 'Weighted Round Robin',
        'least_connections': 'Least Connections',
        'least_response_time': 'Least Response Time',
        'random': 'Random'
    }
    
    current_algo = redis_client.get('load_balancer:algorithm') or 'round_robin' if redis_client else 'round_robin'
    
    selected_algo = st.sidebar.selectbox(
        "Select Algorithm",
        algorithms,
        index=algorithms.index(current_algo) if current_algo in algorithms else 0,
        format_func=lambda x: algo_names.get(x, x)
    )
    
    if st.sidebar.button("🔄 Switch Algorithm"):
        if redis_client:
            redis_client.set('load_balancer:algorithm_override', selected_algo)
            st.sidebar.success(f"Switching to {algo_names[selected_algo]}")
    
    st.sidebar.markdown("---")
    
    # Worker Scenario Selection
    st.sidebar.subheader("🖥️ Worker Scenario")
    
    scenarios = {
        'equal_weights': 'Equal Weights - All workers same capacity',
        'one_slow_worker': 'One Slow Worker - Worker-3 has 500ms delay',
        'heterogeneous': 'Heterogeneous (Default) - Different weights',
        'two_slow_workers': 'Two Slow Workers - Worker-1 & Worker-3 delayed'
    }
    
    current_scenario = redis_client.get('current_scenario') or 'heterogeneous' if redis_client else 'heterogeneous'
    
    selected_scenario = st.sidebar.selectbox(
        "Select Scenario",
        list(scenarios.keys()),
        index=list(scenarios.keys()).index(current_scenario) if current_scenario in scenarios else 2,
        format_func=lambda x: scenarios.get(x, x)
    )
    
    if st.sidebar.button("🎬 Apply Scenario"):
        try:
            import requests as req
            response = req.post('http://load-balancer:8000/scenario', json={'scenario': selected_scenario}, timeout=5)
            if response.status_code == 200:
                st.sidebar.success(f"Scenario applied: {scenarios[selected_scenario].split(' - ')[0]}")
            else:
                st.sidebar.error("Failed to apply scenario")
        except Exception as e:
            st.sidebar.error(f"Error: {e}")
    
    # Show current scenario info
    scenario_info = {
        'equal_weights': "⚖️ All workers have weight=1, no delays",
        'one_slow_worker': "🐢 Worker-3 has +500ms delay",
        'heterogeneous': "📊 Weights: W1=1, W2=2, W3=1, W4=3",
        'two_slow_workers': "🐢🐢 W1=+300ms, W3=+500ms delay"
    }
    st.sidebar.caption(scenario_info.get(current_scenario, ""))
    
    st.sidebar.markdown("---")
    
    # Traffic control
    st.sidebar.subheader("📊 Traffic Control")
    
    pattern = st.sidebar.selectbox(
        "Traffic Pattern",
        ['mixed', 'normal', 'burst', 'idle'],
        format_func=lambda x: x.capitalize()
    )
    
    rate_multiplier = st.sidebar.slider(
        "Rate Multiplier",
        min_value=0.1,
        max_value=5.0,
        value=1.0,
        step=0.1
    )
    
    if st.sidebar.button("🚀 Apply Traffic Settings"):
        if redis_client:
            redis_client.set('generator:pattern_override', pattern)
            redis_client.set('generator:rate_multiplier', str(rate_multiplier))
            st.sidebar.success("Traffic settings applied")
    
    st.sidebar.markdown("---")
    
    # Reset controls
    st.sidebar.subheader("🔧 System Controls")
    
    col1, col2 = st.sidebar.columns(2)
    
    with col1:
        if st.button("Reset Metrics"):
            if redis_client:
                # Reset algorithm metrics
                for algo in algorithms:
                    redis_client.delete(f'algorithm_metrics:{algo}')
                redis_client.delete('lb_request_metrics')
                st.sidebar.success("Metrics reset")
    
    with col2:
        if st.button("Stop Generator"):
            if redis_client:
                redis_client.set('generator:stop', 'true')
                st.sidebar.warning("Generator stopped")
    
    st.sidebar.markdown("---")
    
    # Refresh rate
    st.sidebar.subheader("⏱️ Dashboard Settings")
    refresh = st.sidebar.slider("Refresh Rate (sec)", 1, 10, REFRESH_RATE)
    
    return refresh


def render_metrics_overview(metrics: dict, generator_metrics: dict):
    """Render main metrics overview."""
    st.subheader("📈 Real-time Metrics Overview")
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric(
            "Current Algorithm",
            metrics['algorithm'].replace('_', ' ').title(),
            delta=None
        )
    
    with col2:
        st.metric(
            "Total Requests",
            f"{metrics['total_requests']:,}",
            delta=f"+{metrics['throughput']:.1f}/s"
        )
    
    with col3:
        st.metric(
            "Avg Response Time",
            f"{metrics['avg_response_time']*1000:.1f}ms",
            delta=None
        )
    
    with col4:
        st.metric(
            "Throughput",
            f"{metrics['throughput']:.1f} req/s",
            delta=None
        )
    
    # Generator status
    st.markdown("---")
    st.subheader("🌐 Traffic Generator Status")
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Messages Sent", f"{generator_metrics['messages_sent']:,}")
    
    with col2:
        pattern_colors = {'normal': '🟢', 'burst': '🔴', 'idle': '🟡', 'unknown': '⚪'}
        st.metric(
            "Traffic Pattern",
            f"{pattern_colors.get(generator_metrics['current_pattern'], '⚪')} {generator_metrics['current_pattern'].capitalize()}"
        )
    
    with col3:
        st.metric("Current Rate", f"{generator_metrics['current_rate']} req/s")
    
    with col4:
        st.metric("Rate Multiplier", f"{generator_metrics['rate_multiplier']:.1f}x")


def render_worker_stats(workers: list):
    """Render worker statistics."""
    st.subheader("🖥️ Worker Nodes Status")
    
    if not workers:
        st.warning("No worker data available")
        return
    
    cols = st.columns(len(workers))
    
    for i, worker in enumerate(workers):
        with cols[i]:
            status = "🟢 Healthy" if worker['healthy'] else "🔴 Unhealthy"
            
            st.markdown(f"### {worker['id']}")
            st.markdown(f"**Status:** {status}")
            st.markdown(f"**Weight:** {worker['weight']}")
            
            st.metric("Active Connections", worker['active_connections'])
            st.metric("Total Requests", f"{worker['total_requests']:,}")
            st.metric("Avg Response Time", f"{worker['avg_response_time']*1000:.1f}ms")


def render_algorithm_comparison(comparison: dict):
    """Render algorithm comparison charts."""
    st.subheader("📊 Algorithm Comparison")
    
    if not comparison:
        st.info("Run tests with different algorithms to see comparison data")
        return
    
    # Prepare data for charts
    data = []
    for algo, metrics in comparison.items():
        data.append({
            'Algorithm': algo.replace('_', ' ').title(),
            'Total Requests': metrics['total_requests'],
            'Successful': metrics['successful_requests'],
            'Failed': metrics['failed_requests'],
            'Avg Response Time (ms)': metrics['avg_response_time'] * 1000
        })
    
    df = pd.DataFrame(data)
    
    if df.empty or df['Total Requests'].sum() == 0:
        st.info("No comparison data available yet")
        return
    
    col1, col2 = st.columns(2)
    
    with col1:
        # Response time comparison
        fig_rt = px.bar(
            df,
            x='Algorithm',
            y='Avg Response Time (ms)',
            title='Average Response Time by Algorithm',
            color='Algorithm',
            color_discrete_sequence=px.colors.qualitative.Set2
        )
        fig_rt.update_layout(showlegend=False)
        st.plotly_chart(fig_rt, use_container_width=True)
    
    with col2:
        # Total requests pie chart
        fig_pie = px.pie(
            df,
            values='Total Requests',
            names='Algorithm',
            title='Request Distribution by Algorithm'
        )
        st.plotly_chart(fig_pie, use_container_width=True)
    
    # Request distribution
    col3, col4 = st.columns(2)
    
    with col3:
        fig_req = px.bar(
            df,
            x='Algorithm',
            y=['Successful', 'Failed'],
            title='Request Success/Failure by Algorithm',
            barmode='stack',
            color_discrete_map={'Successful': '#00d4aa', 'Failed': '#ff6b6b'}
        )
        st.plotly_chart(fig_req, use_container_width=True)
    
    with col4:
        # Throughput comparison
        if 'Avg Response Time (ms)' in df.columns:
            fig_throughput = px.bar(
                df,
                x='Algorithm',
                y='Total Requests',
                title='Total Requests by Algorithm',
                color='Algorithm',
                color_discrete_sequence=px.colors.qualitative.Set3
            )
            fig_throughput.update_layout(showlegend=False)
            st.plotly_chart(fig_throughput, use_container_width=True)


def render_request_distribution(workers: list):
    """Render request distribution across workers."""
    st.subheader("📈 Request Distribution Across Workers")
    
    if not workers:
        return
    
    col1, col2 = st.columns(2)
    
    with col1:
        # Requests per worker
        fig = px.bar(
            x=[w['id'] for w in workers],
            y=[w['total_requests'] for w in workers],
            title='Total Requests per Worker',
            labels={'x': 'Worker', 'y': 'Requests'},
            color=[w['id'] for w in workers],
            color_discrete_sequence=px.colors.qualitative.Pastel
        )
        fig.update_layout(showlegend=False)
        st.plotly_chart(fig, use_container_width=True)
    
    with col2:
        # Active connections gauge
        fig = go.Figure()
        
        for worker in workers:
            fig.add_trace(go.Bar(
                name=worker['id'],
                x=[worker['id']],
                y=[worker['active_connections']],
                text=[worker['active_connections']],
                textposition='auto'
            ))
        
        fig.update_layout(
            title='Current Active Connections',
            xaxis_title='Worker',
            yaxis_title='Active Connections',
            showlegend=False
        )
        st.plotly_chart(fig, use_container_width=True)


def render_time_series(request_metrics: list):
    """Render time series charts of response times."""
    st.subheader("⏱️ Response Time Trends")
    
    if not request_metrics:
        st.info("Waiting for request data...")
        return
    
    # Convert to DataFrame
    df = pd.DataFrame(request_metrics)
    
    if 'timestamp' in df.columns:
        df['timestamp'] = pd.to_datetime(df['timestamp'])
        df = df.sort_values('timestamp')
    
    if 'response_time' in df.columns:
        df['response_time_ms'] = df['response_time'] * 1000
        
        # Moving average
        df['moving_avg'] = df['response_time_ms'].rolling(window=10, min_periods=1).mean()
        
        fig = go.Figure()
        
        fig.add_trace(go.Scatter(
            x=df['timestamp'] if 'timestamp' in df.columns else df.index,
            y=df['response_time_ms'],
            mode='lines',
            name='Response Time',
            line=dict(color='lightblue', width=1),
            opacity=0.6
        ))
        
        fig.add_trace(go.Scatter(
            x=df['timestamp'] if 'timestamp' in df.columns else df.index,
            y=df['moving_avg'],
            mode='lines',
            name='Moving Average (10)',
            line=dict(color='orange', width=2)
        ))
        
        fig.update_layout(
            title='Response Time Over Time',
            xaxis_title='Time',
            yaxis_title='Response Time (ms)',
            hovermode='x unified'
        )
        
        st.plotly_chart(fig, use_container_width=True)


def render_weighted_rr_explanation():
    """Render explanation of Weighted Round Robin algorithm."""
    st.subheader("🔍 Weighted Round Robin - How It Works")
    
    st.markdown("""
    **Weighted Round Robin** distributes requests based on server capacity (weight).
    
    In this Docker setup, weights correspond to resource allocations:
    
    | Worker | CPU Limit | Memory | Weight | Request Share |
    |--------|-----------|--------|--------|---------------|
    | worker-1 | 0.5 cores | 256 MB | 1 | ~14% |
    | worker-2 | 1.0 cores | 512 MB | 2 | ~29% |
    | worker-3 | 0.5 cores | 256 MB | 1 | ~14% |
    | worker-4 | 1.5 cores | 768 MB | 3 | ~43% |
    
    **Key Benefits:**
    - ✅ Matches load to server capacity
    - ✅ Prevents overloading weak servers
    - ✅ Maximizes resource utilization
    
    **Comparison with Round Robin:**
    - Round Robin: Equal distribution (25% each)
    - Weighted RR: Proportional distribution based on capacity
    """)


def main():
    """Main dashboard function."""
    render_header()
    
    # Get Redis connection
    redis_client = get_redis_connection()
    
    if not redis_client:
        st.error("⚠️ Cannot connect to Redis. Make sure the system is running.")
        st.info("Start the system with: `docker-compose up -d`")
        return
    
    # Render sidebar and get refresh rate
    refresh_rate = render_sidebar(redis_client)
    
    # Fetch all metrics
    lb_metrics = get_load_balancer_metrics(redis_client)
    workers = get_worker_stats(redis_client)
    generator_metrics = get_generator_metrics(redis_client)
    comparison = get_algorithm_comparison(redis_client)
    request_metrics = get_request_metrics_history(redis_client)
    
    # Render main content
    render_metrics_overview(lb_metrics, generator_metrics)
    
    st.markdown("---")
    
    # Tabs for different views
    tab1, tab2, tab3 = st.tabs([
        "👥 Worker Status", 
        "📊 Algorithm Comparison", 
        "📈 Request Trends"
    ])
    
    with tab1:
        render_worker_stats(workers)
        render_request_distribution(workers)
    
    with tab2:
        render_algorithm_comparison(comparison)
    
    with tab3:
        render_time_series(request_metrics)
    
    # Auto-refresh
    time.sleep(refresh_rate)
    st.rerun()


if __name__ == '__main__':
    main()
