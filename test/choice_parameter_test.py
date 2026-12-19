# -*- coding: utf-8 -*-
#
# Copyright 2012-2015 Spotify AB
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

from helpers import unittest

import luigi


class ChoiceParameterTest(unittest.TestCase):
    def test_parse_str(self):
        d = luigi.ChoiceParameter(choices=["1", "2", "3"])
        self.assertEqual("3", d.parse("3"))

    def test_parse_int(self):
        d = luigi.ChoiceParameter(var_type=int, choices=[1, 2, 3])
        self.assertEqual(3, d.parse(3))

    def test_parse_int_conv(self):
        d = luigi.ChoiceParameter(var_type=int, choices=[1, 2, 3])
        self.assertEqual(3, d.parse("3"))

    def test_invalid_choice(self):
        d = luigi.ChoiceParameter(choices=["1", "2", "3"])
        self.assertRaises(ValueError, lambda: d.parse("xyz"))

    def test_invalid_choice_type(self):
        self.assertRaises(AssertionError, lambda: luigi.ChoiceParameter(var_type=int, choices=[1, 2, "3"]))

    def test_choices_parameter_exception(self):
        self.assertRaises(luigi.parameter.ParameterException, lambda: luigi.ChoiceParameter(var_type=int))

    def test_hash_str(self):
        class Foo(luigi.Task):
            args = luigi.ChoiceParameter(var_type=str, choices=["1", "2", "3"])

        p = luigi.ChoiceParameter(var_type=str, choices=["3", "2", "1"])
        self.assertEqual(hash(Foo(args="3").args), hash(p.parse("3")))

    def test_serialize_parse(self):
        a = luigi.ChoiceParameter(var_type=str, choices=["1", "2", "3"])
        b = "3"
        self.assertEqual(b, a.parse(a.serialize(b)))

    def test_invalid_choice_task(self):
        class Foo(luigi.Task):
            args = luigi.ChoiceParameter(var_type=str, choices=["1", "2", "3"])

        self.assertRaises(ValueError, lambda: Foo(args="4"))

    def test_parse_bool_false(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        self.assertIs(parameter.parse("False"), False)
        self.assertIs(parameter.parse("false"), False)
        self.assertIs(parameter.parse("FaLsE"), False)

    def test_parse_bool_true(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        self.assertIs(parameter.parse("True"), True)
        self.assertIs(parameter.parse("true"), True)
        self.assertIs(parameter.parse("TrUe"), True)

    def test_preserve_non_string_bool_conversion(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        self.assertIs(parameter.parse(False), False)
        self.assertIs(parameter.parse(True), True)
        self.assertIs(parameter.parse(0), False)
        self.assertIs(parameter.parse(1), True)

    def test_serialize_parse_bool_false(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        self.assertEqual(parameter.serialize(False), "False")
        self.assertIs(parameter.parse(parameter.serialize(False)), False)

    def test_serialize_parse_bool_true(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        self.assertEqual(parameter.serialize(True), "True")
        self.assertIs(parameter.parse(parameter.serialize(True)), True)

    def test_bool_task_params_false_round_trip(self):
        class BooleanChoiceTask(luigi.Task):
            flag = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        task = BooleanChoiceTask(flag=False)
        serialized = task.to_str_params()
        self.assertEqual(serialized, {"flag": "False"})

        restored = BooleanChoiceTask.from_str_params(serialized)

        self.assertIs(restored.flag, False)
        self.assertEqual(restored.task_id, task.task_id)

    def test_bool_task_params_true_round_trip(self):
        class BooleanChoiceTask(luigi.Task):
            flag = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        task = BooleanChoiceTask(flag=True)
        serialized = task.to_str_params()
        self.assertEqual(serialized, {"flag": "True"})

        restored = BooleanChoiceTask.from_str_params(serialized)

        self.assertIs(restored.flag, True)
        self.assertEqual(restored.task_id, task.task_id)

    def test_false_only_bool_choice_round_trip(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False])

        self.assertIs(parameter.parse(parameter.serialize(False)), False)
        self.assertRaises(ValueError, parameter.parse, "True")

    def test_invalid_bool_strings(self):
        parameter = luigi.ChoiceParameter(var_type=bool, choices=[False, True])

        for value in ["not-a-boolean", "", "1", "0", " false "]:
            self.assertRaises(ValueError, parameter.parse, value)

    def test_float_choice_round_trip(self):
        parameter = luigi.ChoiceParameter(var_type=float, choices=[0.1, 0.2])

        self.assertEqual(parameter.parse(parameter.serialize(0.1)), 0.1)
        self.assertRaises(ValueError, parameter.parse, "0.3")
        self.assertRaises(ValueError, parameter.parse, "not-a-number")

    def test_string_boolean_choices_stay_strings(self):
        parameter = luigi.ChoiceParameter(var_type=str, choices=["False", "True"])

        self.assertEqual(parameter.parse(parameter.serialize("False")), "False")
        self.assertEqual(parameter.parse(parameter.serialize("True")), "True")
