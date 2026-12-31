# Demo: a transfer that survives a crash

The programs from the recording in the main README. Start the two databases from step 2 of the
[quickstart](https://aljasem-tech.github.io/multids/quickstart/), then:

```bash
pip install "multids[mysql,postgres,s3,local]"
python seed.py                  # 100,000 orders in MySQL; drops both orders tables first
python copy_orders.py           # kill the process halfway
python copy_orders.py           # continues from orders.checkpoint.json
python check_copy.py            # compares every record
python export_orders.py local   # or: s3, with your credentials and your own bucket name in the file
```

To start over, delete `orders.checkpoint.json` and run `seed.py` again.
