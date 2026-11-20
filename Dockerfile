# Use Python 3.12 as the base image
FROM python:3.12-slim

# Define the working directory inside the container
WORKDIR /app

# Configure Python
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source code
COPY . .

# Document the Streamlit port
EXPOSE 8501

# Start Streamlit
CMD ["python", "-m", "streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]