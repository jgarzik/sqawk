//! Integration tests for LIMIT and OFFSET functionality
//!
//! Tests for SQL queries with LIMIT and OFFSET clauses in various contexts
//! including with ORDER BY, aggregate functions, and GROUP BY.

use crate::helpers::{get_departments_file, get_duplicates_file, get_sample_file};

#[test]
fn test_limit_basic() -> Result<(), Box<dyn std::error::Error>> {
    // Test basic LIMIT functionality
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT * FROM sample LIMIT 2")
        .arg(get_sample_file().to_str().unwrap())
        .arg("-vv");

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Verify verbose output contains LIMIT indication
    assert!(
        stderr.contains("Applying LIMIT/OFFSET"),
        "Missing 'Applying LIMIT/OFFSET' in stderr"
    );

    // Check that the output contains the expected data
    assert!(stdout.contains("id,name,age"), "Header should be present");
    assert!(stdout.contains("1,Alice,32"), "First row should be present");
    assert!(stdout.contains("2,Bob,25"), "Second row should be present");

    // Make sure limited rows are not present
    assert!(
        !stdout.contains("3,Charlie,35"),
        "Third row should not be present"
    );
    assert!(
        !stdout.contains("4,Dave,28"),
        "Fourth row should not be present"
    );

    Ok(())
}

#[test]
fn test_limit_with_offset() -> Result<(), Box<dyn std::error::Error>> {
    // Test LIMIT with OFFSET
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT * FROM sample LIMIT 2 OFFSET 1")
        .arg(get_sample_file().to_str().unwrap())
        .arg("-vv");

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Verify verbose output contains LIMIT indication
    assert!(
        stderr.contains("Applying LIMIT/OFFSET"),
        "Missing 'Applying LIMIT/OFFSET' in stderr"
    );

    // Check that the output contains the expected data
    assert!(stdout.contains("id,name,age"), "Header should be present");
    assert!(stdout.contains("2,Bob,25"), "First row should be present");
    assert!(
        stdout.contains("3,Charlie,35"),
        "Second row should be present"
    );

    // Make sure limited and offset rows are not present
    assert!(
        !stdout.contains("1,Alice,30"),
        "First original row should not be present due to offset"
    );
    assert!(
        !stdout.contains("4,Dave,28"),
        "Fourth row should not be present due to limit"
    );

    Ok(())
}

#[test]
fn test_limit_with_order_by() -> Result<(), Box<dyn std::error::Error>> {
    // Test LIMIT with ORDER BY
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT * FROM sample ORDER BY age DESC LIMIT 2")
        .arg(get_sample_file().to_str().unwrap())
        .arg("-vv");

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Verify stderr contains expected messages in the right order
    assert!(
        stderr.contains("Applying ORDER BY"),
        "Missing 'Applying ORDER BY' in stderr"
    );
    assert!(
        stderr.contains("Applying LIMIT/OFFSET"),
        "Missing 'Applying LIMIT/OFFSET' in stderr"
    );

    // Check output contains the correct sorted rows with limit
    assert!(stdout.contains("id,name,age"), "Header should be present");
    assert!(
        stdout.contains("3,Charlie,35"),
        "First row (highest age) should be present"
    );
    assert!(
        stdout.contains("1,Alice,32"),
        "Second row (second highest age) should be present"
    );

    // Make sure other rows are not present
    assert!(
        !stdout.contains("2,Bob,25"),
        "Row with age 25 should not be present"
    );
    assert!(
        !stdout.contains("4,Dave,28"),
        "Row with age 28 should not be present"
    );

    Ok(())
}

#[test]
fn test_limit_with_aggregates() -> Result<(), Box<dyn std::error::Error>> {
    // Test LIMIT with aggregate functions and GROUP BY
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT department, COUNT(*) AS count, AVG(salary) AS avg_salary FROM departments GROUP BY department ORDER BY avg_salary DESC LIMIT 2")
        .arg(get_departments_file().to_str().unwrap());

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Check output contains header and expected departments
    assert!(
        stdout.contains("department,count,avg_salary"),
        "Header should be present"
    );

    // Check Engineering department has highest average salary and appears first
    assert!(
        stdout.contains("Engineering,3,"),
        "Row for Engineering department should be present"
    );

    // Check Marketing department has second highest average salary
    assert!(
        stdout.contains("Marketing,2,"),
        "Row for Marketing department should be present"
    );

    // Finance department should be excluded by the LIMIT
    assert!(
        !stdout.contains("Finance"),
        "Finance department should not be present due to LIMIT"
    );

    Ok(())
}

#[test]
fn test_distinct_with_limit() -> Result<(), Box<dyn std::error::Error>> {
    // Test DISTINCT with LIMIT and OFFSET
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT DISTINCT department, role FROM duplicates ORDER BY department ASC LIMIT 3 OFFSET 1")
        .arg(get_duplicates_file().to_str().unwrap())
        .arg("-vv");

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Verify stderr contains expected messages
    assert!(
        stderr.contains("Applying DISTINCT"),
        "Missing 'Applying DISTINCT' in stderr"
    );
    assert!(
        stderr.contains("Applying ORDER BY"),
        "Missing 'Applying ORDER BY' in stderr"
    );
    assert!(
        stderr.contains("Applying LIMIT/OFFSET"),
        "Missing 'Applying LIMIT/OFFSET' in stderr"
    );

    // Check output contains the expected header and rows
    assert!(
        stdout.contains("department,role"),
        "Header should be present"
    );

    // With department ASC ordering and offset 1, we should skip "Engineering,Developer"
    // and get "Engineering,Manager", "Finance,Analyst", and "HR,Manager"
    assert!(
        stdout.contains("Engineering,Manager"),
        "Row with Engineering,Manager should be present"
    );
    assert!(
        stdout.contains("Finance,Analyst"),
        "Row with Finance,Analyst should be present"
    );
    assert!(
        stdout.contains("HR,Manager"),
        "Row with HR,Manager should be present"
    );

    // Verify that excluded rows are not present
    assert!(
        !stdout.contains("Engineering,Developer"),
        "Engineering,Developer should be excluded due to OFFSET"
    );
    assert!(
        !stdout.contains("Marketing"),
        "Marketing should not be present due to LIMIT"
    );

    Ok(())
}

#[test]
fn test_zero_limit() -> Result<(), Box<dyn std::error::Error>> {
    // Test LIMIT 0 (should return only the header)
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT * FROM sample LIMIT 0")
        .arg(get_sample_file().to_str().unwrap())
        .arg("-vv");

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Verify stderr contains LIMIT indication
    assert!(
        stderr.contains("Applying LIMIT/OFFSET"),
        "Missing 'Applying LIMIT/OFFSET' in stderr"
    );

    // Check output contains the header
    assert!(stdout.contains("id,name,age"), "Header should be present");

    // Check that no data rows are present
    assert!(
        !stdout.contains("Alice"),
        "Row with Alice should not be present"
    );
    assert!(
        !stdout.contains("Bob"),
        "Row with Bob should not be present"
    );
    assert!(
        !stdout.contains("Charlie"),
        "Row with Charlie should not be present"
    );
    assert!(
        !stdout.contains("Dave"),
        "Row with Dave should not be present"
    );

    Ok(())
}

#[test]
fn test_offset_beyond_table_size() -> Result<(), Box<dyn std::error::Error>> {
    // Test OFFSET beyond table size (should return only the header)
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.arg("-s")
        .arg("SELECT * FROM sample LIMIT 10 OFFSET 10")
        .arg(get_sample_file().to_str().unwrap())
        .arg("-vv");

    // Execute the command and capture its output
    let output = cmd.output()?;
    let success = output.status.success();
    let stderr = String::from_utf8(output.stderr)?;
    let stdout = String::from_utf8(output.stdout)?;

    // Verify the command succeeded
    assert!(success, "Command failed");

    // Verify stderr contains LIMIT indication
    assert!(
        stderr.contains("Applying LIMIT/OFFSET"),
        "Missing 'Applying LIMIT/OFFSET' in stderr"
    );

    // Check output contains the header
    assert!(stdout.contains("id,name,age"), "Header should be present");

    // Check that no data rows are present (offset is beyond table size)
    assert!(
        !stdout.contains("Alice"),
        "Row with Alice should not be present"
    );
    assert!(
        !stdout.contains("Bob"),
        "Row with Bob should not be present"
    );
    assert!(
        !stdout.contains("Charlie"),
        "Row with Charlie should not be present"
    );
    assert!(
        !stdout.contains("Dave"),
        "Row with Dave should not be present"
    );

    Ok(())
}

#[test]
fn ordered_limit_keeps_first_ties_and_respects_distinct() {
    let mut cmd = assert_cmd::cargo::cargo_bin_cmd!("sqawk");
    cmd.args([
        "--no-output-header",
        "-s",
        "SELECT id FROM stdin ORDER BY k DESC NULLS LAST LIMIT 1+2;
         SELECT DISTINCT k FROM stdin ORDER BY k DESC LIMIT 3;
         SELECT id FROM stdin ORDER BY k DESC LIMIT 2 OFFSET 3;
         SELECT count(*) FROM (SELECT id FROM stdin ORDER BY k LIMIT -1);
         SELECT id FROM stdin ORDER BY id DESC LIMIT 2",
    ])
    .arg("-")
    .write_stdin("id,k\n1,\n2,5\n3,5\n4,4\n5,5\n6,3\n7,4\n8,5\n9,5\n10,6\n")
    .assert()
    .success()
    .stdout("10\n2\n3\n6\n5\n4\n5\n8\n10\n10\n9\n");
}

#[test]
fn ordered_prefix_matches_full_sort_at_cutoff() {
    let mut data = String::from("id,k\n");
    for id in 0..200 {
        let key = ["a", "B", "A", "", "c", "b", "C"][id % 7];
        data.push_str(&format!("{id},{key}\n"));
    }
    let query = "SELECT id FROM stdin ORDER BY k COLLATE NOCASE NULLS LAST";
    let run = |suffix: &str| {
        assert_cmd::cargo::cargo_bin_cmd!("sqawk")
            .args([
                "--no-output-header",
                "-s",
                &format!("{query} {suffix}"),
                "-",
            ])
            .write_stdin(data.clone())
            .assert()
            .success()
            .get_output()
            .stdout
            .clone()
    };
    let full = String::from_utf8(run("")).unwrap();
    for limit in [1, 64, 65] {
        let expected: String = full.split_inclusive('\n').take(limit).collect();
        assert_eq!(run(&format!("LIMIT {limit}")), expected.as_bytes());
    }
}
