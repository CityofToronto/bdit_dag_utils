#!/bin/bash

# ./airflow_setup.sh airflow_setup.ini
# exit upon any error
set -e

# copy file $1 to $2 if $1 exists and isn't already the same file as $2
cp2() {
    if [[ ! -e $1 ]]; then
        return 0
    elif [[ -e $2 && $1 -ef $2 ]]; then
        echo "$1 is already in place, skipping copy."
    else
        cp "$1" "$2"
    fi
}

#
check_os() { cat /etc/os-release | grep '^ID=.*' | cut -d= -f2; }

#this can be used to update config, if necessary (not currently in use)
update_file() {
    # replace pattern $1 with text $2 in file $3
    # update_file "\(^dags_folder = .*$\)" "dags_folder = abcd" "test"
    if ! (sed -i "s/$1/$2/ w /dev/stdout" $3 | grep -q "$2"); then
        echo "Failed to update $1"
    fi
}

# run command $@ as the airflow user: via sudo on ubuntu, directly on-prem (using pbrun su - airflow)
as_airflow() {
    if (check_os | grep -q 'ubuntu'); then
        sudo -u airflow "$@"
    else
        "$@"
    fi
}

# for running commands as airflow user via ubuntu sudo
run_as_airflow() {
    as_airflow bash -c '
        set -a; [[ -f "$1" ]] && source "$1"; set +a
        [[ -e "$2/bin/activate" ]] && source "$2/bin/activate"
        shift 2
        "$@"
    ' _ "$OLD_ENV_FILE" "$AIRFLOW_VENV" "$@"
}

backup_airflow() {
    # create the backup folder if it doesn't exist
    [[ ! -d $BACKUP_PATH ]] && mkdir $BACKUP_PATH
    echo "Backing up the old Airflow installation into ${BACKUP_PATH}"

    source $OLD_AIRFLOW_VENV/bin/activate
    old_airflow_version=`airflow version`
    deactivate
    echo "Airflow ${old_airflow_version}: backed up on `date +'%Y_%m_%d_%H_%M'`" > "${BACKUP_PATH}/README"

    # backup the venv folder
    [[ ! -d "${BACKUP_PATH}/venv" ]] && mkdir "${BACKUP_PATH}/venv"
    cp -r $OLD_AIRFLOW_VENV "${BACKUP_PATH}/venv"
    # Airflow home folder (including the configuration file)
    [[ ! -d "${BACKUP_PATH}/home" ]] && mkdir "${BACKUP_PATH}/home"
    cp -r $OLD_AIRFLOW_HOME "${BACKUP_PATH}/home"
    # Airflow env file
    [[ ! -d "${BACKUP_PATH}/files" ]] && mkdir "${BACKUP_PATH}/files"
    cp $OLD_ENV_FILE "${BACKUP_PATH}/files"
    # setup config
    cp $1 "${BACKUP_PATH}/files"
    # service files
    cp /etc/systemd/system/airflow-api-server.service "${BACKUP_PATH}/files"
    cp /etc/systemd/system/airflow-dag-processor.service "${BACKUP_PATH}/files"
    cp /etc/systemd/system/airflow-scheduler.service "${BACKUP_PATH}/files"
    cp /etc/systemd/system/airflow-triggerer.service "${BACKUP_PATH}/files"
    # backup the database
    echo "Enter the password of the PostgreSQL user: $PG_ADMIN"
    pg_dump -h $PG_HOST_ADDRESS -U $PG_ADMIN --create $OLD_PG_DATABASE > "${BACKUP_PATH}/files/database_`date +'%Y_%m_%d_%H_%M'`"
}

#check if $1 GB of free space is available in the home folder before backup
check_free_space() {
    if [ $(df $HOME | awk 'NR==2 {print $4}') -lt $(($1 * 1024 * 1024)) ]; then
        echo "Error: Less than $1 GB free in $HOME"
        exit 128
    else
        echo "Found more than $1 GB free in $HOME, continuing."
    fi
}

setup_venv() {
    if [[ -d "${AIRFLOW_VENV}" ]]; then
        read -p "Do you want to overwrite ${AIRFLOW_VENV}? [Y/n]" overwrite_flag
        if [ ${overwrite_flag,,} == 'n' ]; then
            exit 1
        else
            rm -rf $AIRFLOW_VENV
        fi
    fi
    run_as_airflow python${PYTHON_VERSION} -m venv $AIRFLOW_VENV
}

#migrate airflow database
initialize_airflow_db() {
    echo "Migrating Airflow database..."
    run_as_airflow airflow db migrate
    echo "Checking if migrations successful..."
    run_as_airflow airflow db check-migrations
    run_as_airflow airflow db check && echo "Initialized Airflow database successfully..."
}

setup_airflow() {
    echo "Installing Airflow ${AIRFLOW_VERSION} on ${PYTHON_VERSION}..."
    CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-no-providers-${PYTHON_VERSION}.txt"
    if [ $ON_PREM_SERVER == 'True' ]; then
        python -m pip install --proxy=http://$proxy_username:$proxy_pass@proxy.toronto.ca:8080 --upgrade pip
        python -m pip install --proxy=http://$proxy_username:$proxy_pass@proxy.toronto.ca:8080 --no-cache-dir pip-tools
        pip-sync ${REQUIREMENTS}
    else
        run_as_airflow python -m pip install --upgrade pip
        run_as_airflow python -m pip install --no-cache-dir pip-tools
        run_as_airflow pip-sync ${REQUIREMENTS}
    fi
    echo "Successfully installed Airflow ${AIRFLOW_VERSION}"
}

setup_airflow_env() {
    if [[ -f "${INPUT_ENV_FILE}" ]]; then
        if [[ -f "${OLD_ENV_FILE}" ]]; then
            read -p "Do you want to overwrite the environment variable file ${OLD_ENV_FILE}? [Y/n]" overwrite_flag
            if [ ${overwrite_flag,,} == 'y' ]; then
                cp2 "${INPUT_ENV_FILE}" "${OLD_ENV_FILE}"
            fi
        else
            cp2 "${INPUT_ENV_FILE}" "${OLD_ENV_FILE}"
        fi
        chmod 777 $OLD_ENV_FILE
        set -a; source $OLD_ENV_FILE; set +a
    else
        echo "The environment variable file ${INPUT_ENV_FILE} doesn't exist"
        exit 1
    fi
}

manage_airflow_services() {
    local action=$1
    shift  # Remove first argument, rest are service names
    local services=("$@")
    local sudo_cmd
    
    # Default services if none provided
    if [ ${#services[@]} -eq 0 ]; then
        services=("airflow-scheduler" "airflow-api-server" "airflow-dag-processor" "airflow-triggerer")
    fi
    
    # Determine sudo command
    if (check_os | grep -q 'rhel'); then
        sudo_cmd="pbrun"
    elif (check_os | grep -q 'ubuntu'); then
        sudo_cmd="sudo"
    fi
    
    echo "${action^}ing Airflow services: ${services[*]}"
    
    for service in "${services[@]}"; do
        echo "  $sudo_cmd /bin/systemctl $action $service"
        $sudo_cmd /bin/systemctl $action $service
    done
}

# read the installation parameters
#=================================
# 1. from config file
if [ $# -eq 0 ]; then
    echo "Please, input a configuration file"
    exit 128
else
    source $1
fi
if [ -z "${PYTHON_VERSION}" ]; then
    echo "PYTHON_VERSION must be set in $1 (e.g. PYTHON_VERSION=3.12)"
    exit 128
fi
if ! command -v python${PYTHON_VERSION} >/dev/null 2>&1; then
    echo "python${PYTHON_VERSION} was not found on this machine"
    exit 128
fi
# 2. proxy username & password for on-prem servers
if [[ ${USE_PROXY,,} == 'True' ]]; then
    echo "Enter a Novell username and password to set up the proxy settings"
    read -p "Username:" proxy_username
    read -rsp "Password:" proxy_pass
    echo
fi

#stop airflow services before backing up database
manage_airflow_services stop

# 1. Backup old Airflow installation if needed
#==========================================
read -p "(1/7) Do you want to backup Airflow files? [Y/n]" backup_flag
if [ ${backup_flag,,} == 'y' ]; then
    check_free_space 2
    backup_airflow $1
fi

# set up the new Airflow
#=======================
# 2. set up the virtual environment
read -p "(2/7) Do you want to set up a new venv for Airflow? [Y/n]" response
if [ ${response,,} == 'y' ]; then
    check_free_space 1
    setup_venv
fi
# activate the venv (if it exists)
[[ -e "${AIRFLOW_VENV}/bin/activate" ]] && source $AIRFLOW_VENV/bin/activate

# 3. install Airflow
read -p "(3/7) Do you want to set up Airflow? [Y/n]" response
if [ ${response,,} == 'y' ]; then
    setup_airflow
fi

# 4. set up Airflow env vars
read -p "(4/7) Do you want to create/update Airflow environment variables file? [Y/n]" response
if [ ${response,,} == 'y' ]; then
    setup_airflow_env
fi

# 5. initizlize/upgrade the database
read -p "(5/7) Do you want to migrate the database? [Y/n]" migrate_flag
if [ ${migrate_flag,,} == 'y' ]; then
    initialize_airflow_db
fi

# 6. create/update the service files
# We don't have anything in our service files that changes when we upgrade, since we use the same airflow home and airflow_venv locations.
# Need to manually create new service files at this point during Airflow 3 upgrade as root.
read -rp "(6/7) Have you updated the service files in /etc/systemd/system/ and want to reload systemd now? [Y/n] " update_services
if [[ ${update_services,,} == 'Y' ]]; then
    if (check_os | grep -q 'rhel'); then
        pbrun systemctl daemon-reload
    elif (check_os | grep -q 'ubuntu'); then
        sudo systemctl daemon-reload
    fi
    echo "Reloaded systemd service files."
else
    echo "Skipping systemd reload."
fi

# 7. restart Airflow services
manage_airflow_services restart
