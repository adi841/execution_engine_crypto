import configparser

# Create a ConfigParser object
config = configparser.ConfigParser()

# Loop for each of the 200 sections
for i in range(1, 1000):
    section_name = f"program:python_process_{i}"
    config.add_section(section_name)

    ##
    config.set(section_name, "command", f"/home/suman/run_model.sh {i}")
    config.set(section_name, "autostart", "false")
    config.set(section_name, "process_name", f"model_{i}")
    config.set(section_name, "stopsignal", "KILL")
    config.set(section_name, "stopwaitsecs", "0")
    config.set(section_name, "stopasgroup", "true")    
    config.set(section_name, "killasgroup", "true") 
    config.set(section_name, "autorestart", "false") 
    
    config.set(section_name, "process_name", f"model_{i}")
    
    config.set(section_name, "redirect_stderr", "true")
    config.set(section_name, "stdout_logfile", f"/home/suman/supervisor_logs/python_process_model_{i}.log")
    config.set(section_name, "stdout_logfile_backups", "1")
    config.set(section_name, "stdout_capture_maxbytes", "1MB")
    config.set(section_name, "stderr_logfile", f"/home/suman/supervisor_logs/python_process_model_{i}.err.log")
    config.set(section_name, "stderr_logfile_backups", "1")
    config.set(section_name, "stderr_capture_maxbytes", "1MB")
    config.set(section_name, "user", "suman")
    
    
    # Further logic can be added as per requirement

# Writing to a file
with open('/home/suman/miniconda3/etc/exec.conf', 'w') as configfile:
    config.write(configfile)
