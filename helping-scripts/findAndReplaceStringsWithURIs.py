import pandas as pd
import argparse
from datetime import datetime
import os
import csv

# Create argparse inputs for terminal.
parser = argparse.ArgumentParser()
parser.add_argument('-f', '--file')
parser.add_argument('-d', '--directory')
args = parser.parse_args()

if args.file:
    filename = args.file
else:
    filename = input('Enter metadata filename (including \'.csv\'): ')
if args.directory:
    directory = args.directory
else:
    directory = input('Enter directory containing log csvs: ')

# Read archival or digital object file into DataFrame.
metadata = pd.read_csv(filename, dtype=str)

# Create single DataFrame from taxonomy CSVs.
dataframes = []
for count, file in enumerate(os.listdir(directory)):
    file = directory + "/" + file
    print(file)
    if file.endswith('.csv'):
        new_df = pd.read_csv(file, dtype=str)
        dataframes.append(new_df)

find_replace = pd.concat(dataframes)

agent_name_dict = {}
subject_name_dict = {}
barcode_dict = {}
title_dict = {}
column_labels = {'agent_name': agent_name_dict,
                 'subject_name' : subject_name_dict,
                 'barcode' : barcode_dict,
                 'title': title_dict}


for index, row in find_replace.iterrows():
    for label, string_dict in column_labels.items():
        name = row.get(label)
        uri = row.get('uri')
        if pd.notna(name):
            name = name.strip()
            string_dict[name] = uri

not_found = []


def replace_strings(item_row, csv_label, uri_dict, ref_prefix):
    csv_value = item_row.get(csv_label)
    if pd.notna(csv_value):
        list_value = csv_value.split('|')
        new_list = []
        for item in list_value:
            item = item.strip()
            if ref_prefix is True:
                item_list = item.split(';;')
                for component in item_list:
                    parts = component.split('==')
                    prefix = parts[0]
                    item_value = parts[1]
                    if prefix == 'ref':
                        item_value = item_value.strip()
                        dict_value = uri_dict.get(item_value)
                        if dict_value:
                            new_item = item.replace(item_value, dict_value)
                            new_list.append(new_item)
                        else:
                            not_found.append(item_value)
            else:
                dict_value = uri_dict.get(item)
                if dict_value:
                    new_item = dict_value
                    new_list.append(new_item)
                else:
                    not_found.append(item)
        new_value = '|'.join(new_list)
        item_row[csv_label] = new_value
    return item_row


all_items = []
for index, row in metadata.iterrows():
    row = row
    item_row_1 = replace_strings(row, 'instances', barcode_dict, True)
    item_row_2 = replace_strings(item_row_1, 'subjects', subject_name_dict, False)
    item_row_3 = replace_strings(item_row_2, 'linked_agents', agent_name_dict, True)
    item_row_4 = replace_strings(item_row_3, 'digital_objects', title_dict, True)
    all_items.append(item_row_4)

not_found = set(not_found)
not_found = list(not_found)
with open('not_found.csv', 'w') as myfile:
    wr = csv.writer(myfile, quoting=csv.QUOTE_ALL)
    for item in not_found:
        wr.writerow([item])

# Create CSV for new DataFrame.
filename = filename[:-4]
dt = datetime.now().strftime('%Y-%m-%d%H.%M.%S')
new_metadata = pd.DataFrame.from_records(all_items)
new_filename = 'wReplacements_'+filename+'_'+dt+'.csv'
new_metadata.to_csv(new_filename, index=False, quoting=csv.QUOTE_ALL)
