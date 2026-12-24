import os
import yaml
from pyspark.sql import SparkSession

def get_config(env: str = "local") -> dict:
    """Loads and merges the feature configuration and environment-specific configuration.
    
    Args:
        env: The environment name (e.g. 'local', 'production', 'gcp').
        
    Returns:
        dict: The merged configuration dictionary.
    """
    lib_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(lib_dir, "..", ".."))
    
    config = {}
    
    # Check if we are running inside a zip archive (e.g. AWS Glue --extra-py-files)
    if ".zip" in __file__:
        import zipfile
        # Extract the path to the zip file itself
        parts = __file__.replace("\\", "/").split(".zip")
        zip_path = parts[0] + ".zip"
        
        try:
            with zipfile.ZipFile(zip_path, "r") as z:
                # Read feature config
                try:
                    feature_content = z.read("config/feature_config.yaml").decode("utf-8")
                    config.update(yaml.safe_load(feature_content) or {})
                except KeyError:
                    pass
                # Read env-specific config
                try:
                    env_content = z.read(f"config/environments/{env}.yaml").decode("utf-8")
                    env_config = yaml.safe_load(env_content) or {}
                    for key, val in env_config.items():
                        if isinstance(val, dict) and key in config:
                            config[key].update(val)
                        else:
                            config[key] = val
                except KeyError:
                    pass
        except Exception as e:
            # Fall back to standard filesystem if zip read fails
            pass
            
    # If config is still empty, fall back to standard file-system path reading
    if not config:
        env_file = os.path.join(project_root, "config", "environments", f"{env}.yaml")
        feature_file = os.path.join(project_root, "config", "feature_config.yaml")
        
        if os.path.exists(feature_file):
            with open(feature_file, "r") as f:
                config.update(yaml.safe_load(f) or {})
                
        if os.path.exists(env_file):
            with open(env_file, "r") as f:
                env_config = yaml.safe_load(f) or {}
                for key, val in env_config.items():
                    if isinstance(val, dict) and key in config:
                        config[key].update(val)
                    else:
                        config[key] = val
                        
    # Resolve relative paths in local mode to be absolute relative to the project root
    if config.get("mode") == "local" and "paths" in config:
        for k, v in config["paths"].items():
            if v.startswith("./") or v.startswith("../"):
                config["paths"][k] = os.path.abspath(os.path.join(project_root, v))
                
    return config

def get_spark_session(app_name: str, config_overrides: dict = None) -> SparkSession:
    """Creates or retrieves a SparkSession configured for the environment.
    
    Args:
        app_name: Name of the Spark application.
        config_overrides: Optional Spark configurations to override defaults.
        
    Returns:
        SparkSession: The configured SparkSession.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
    )
    
    # Check if we are running in AWS Glue or locally
    if "AWS_GLUE_JOB_NAME" not in os.environ:
        import sys
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        
        builder = builder.master("local[*]")
        builder = builder.config("spark.sql.shuffle.partitions", "4")
        builder = builder.config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
        builder = builder.config("spark.executor.extraJavaOptions", "-Djava.security.manager=allow")
        builder = builder.config("spark.python.use.daemon", "false")
        
    if config_overrides:
        for k, v in config_overrides.items():
            builder = builder.config(k, v)
            
    return builder.getOrCreate()

def get_paths(mode: str) -> dict:
    """Returns the paths configuration for the specified execution mode.
    
    Args:
        mode: The execution mode ('local', 'glue', or 'gcs').
        
    Returns:
        dict: A dictionary of paths containing 'raw', 'staged', 'output', and 'quarantine'
              (plus 'artifacts' and 'reports' in 'gcs' mode).
        
    Raises:
        ValueError: If mode is not 'local', 'glue', or 'gcs'.
    """
    if mode == "local":
        config = get_config("local")
    elif mode == "glue":
        config = get_config("production")
    elif mode == "gcs":
        config = get_config("gcp")
        bucket_override = os.environ.get("GCS_BUCKET", "").strip()
        if bucket_override:
            default_bucket = config.get("gcs_bucket", "payflow-pipeline-gcs")
            return {
                k: v.replace(f"gs://{default_bucket}/", f"gs://{bucket_override}/", 1)
                for k, v in config["paths"].items()
            }
    else:
        raise ValueError(f"Unknown mode: {mode}. Must be 'local', 'glue', or 'gcs'.")
        
    return config["paths"]

