datestr=$(date +%Y%m%d_%H%M%S)
nohup python3 /home/sbabu_smythstoys_com/project/scripts/processcsv.py > /home/sbabu_smythstoys_com/project/logging/processcsv_$datestr.log 2>&1 &
