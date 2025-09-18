# transform.py (Corrected)

from datetime import datetime

def transform_record(record):
    """
    Transforms a record by reformatting date strings to be BigQuery compatible.
    """
    # --- Date Transformation Logic ---
    date_fields_to_transform = ['first_purchase_date', 'last_purchase_date']

    for field in date_fields_to_transform:
        if field in record and record[field]:
            try:
                # Parse the date from DD-MM-YYYY format
                date_obj = datetime.strptime(record[field], '%d-%m-%Y')
                # Format the date into YYYY-MM-DD format for BigQuery
                record[field] = date_obj.strftime('%Y-%m-%d')
            except (ValueError, TypeError):
                # If date is invalid or not a string, set to None to avoid errors
                record[field] = None

    return record